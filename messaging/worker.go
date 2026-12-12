package messaging

import (
	"context"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

// processResult is the outcome of processing a message.
type processResult struct {
	ref MessageReference
	ok  bool
}

// --- worker phases (closed → open → running) ---

type closedWorker struct {
	id         WorkerID
	subscriber MessageSubscriber
}

type openWorker struct {
	id         WorkerID
	subscriber MessageSubscriber
	client     MessageConsumerClient
}

type runningWorker struct {
	id         WorkerID
	subscriber MessageSubscriber
	client     MessageConsumerClient

	ctx    context.Context
	cancel context.CancelFunc

	bufferSem      chan struct{}
	concurrencySem chan struct{}

	wg sync.WaitGroup
}

func (w *runningWorker) mws() []SubscriberMiddleware { return w.subscriber.SubscriberMiddlewares() }
func (w *runningWorker) wc() WorkerContext {
	return WorkerContext{Subscriber: w.subscriber, WorkerID: w.id}
}

// open creates the consumer client (wrapped by the Open middleware).
func (w *closedWorker) open(ctx context.Context) (*openWorker, error) {
	wc := WorkerContext{Subscriber: w.subscriber, WorkerID: w.id}
	execution := OpenFunc(func(ctx context.Context, wc WorkerContext) (MessageConsumerClient, error) {
		return w.subscriber.ClientFactory().Create(ctx, w.subscriber, w.id)
	})
	mws := w.subscriber.SubscriberMiddlewares()
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i].Open != nil {
			execution = mws[i].Open(execution)
		}
	}
	client, err := execution(ctx, wc)
	if err != nil {
		return nil, err
	}
	return &openWorker{id: w.id, subscriber: w.subscriber, client: client}, nil
}

// close closes the consumer client (wrapped by the Close middleware).
func (w *openWorker) close(ctx context.Context) error {
	wc := WorkerContext{Subscriber: w.subscriber, WorkerID: w.id}
	return closeClient(ctx, w.client, w.subscriber.SubscriberMiddlewares(), wc)
}

// start subscribes and launches the poll→process→commit pipeline.
func (w *openWorker) start(ctx context.Context) (*runningWorker, error) {
	wc := WorkerContext{Subscriber: w.subscriber, WorkerID: w.id}
	execution := StartFunc(func(ctx context.Context, wc WorkerContext) error {
		return w.client.Subscribe(ctx)
	})
	mws := w.subscriber.SubscriberMiddlewares()
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i].Start != nil {
			execution = mws[i].Start(execution)
		}
	}
	if err := execution(ctx, wc); err != nil {
		return nil, err
	}
	rw := &runningWorker{id: w.id, subscriber: w.subscriber, client: w.client}
	rw.launch(ctx)
	return rw, nil
}

// close closes the running worker's client.
func (w *runningWorker) close(ctx context.Context) error {
	return closeClient(ctx, w.client, w.mws(), w.wc())
}

func closeClient(ctx context.Context, client MessageConsumerClient, mws []SubscriberMiddleware, wc WorkerContext) error {
	execution := CloseFunc(func(ctx context.Context, wc WorkerContext) error {
		return client.Close(ctx)
	})
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i].Close != nil {
			execution = mws[i].Close(execution)
		}
	}
	return execution(ctx, wc)
}

// stop cancels the pipeline, waits for it to drain (respecting stopTimeout),
// then aborts and unsubscribes.
func (w *runningWorker) stop(ctx context.Context) error {
	wc := w.wc()
	execution := StopFunc(func(ctx context.Context, wc WorkerContext) error {
		w.cancel()
		w.waitForShutdown(ctx)
		if err := w.client.Abort(ctx); err != nil {
			return err
		}
		return w.client.Unsubscribe(ctx)
	})
	mws := w.mws()
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i].Stop != nil {
			execution = mws[i].Stop(execution)
		}
	}
	return execution(ctx, wc)
}

// stopAndClose stops then closes the worker.
func (w *runningWorker) stopAndClose(ctx context.Context) error {
	_ = w.stop(ctx)
	w.cancel()
	return w.close(ctx)
}

func (w *runningWorker) waitForShutdown(ctx context.Context) {
	stopTimeout := w.subscriber.StopTimeout()
	if stopTimeout != nil && stopTimeout.InitialDelay() == 0 {
		return // no wait
	}
	if stopTimeout == nil {
		w.wg.Wait()
		return
	}
	tctx, cancel := context.WithTimeout(ctx, stopTimeout.Retrieve(1))
	defer cancel()
	waitWG(tctx, &w.wg)
}

func waitWG(ctx context.Context, wg *sync.WaitGroup) {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// --- pipeline ---

func (w *runningWorker) launch(parent context.Context) {
	w.ctx, w.cancel = context.WithCancel(parent)
	w.bufferSem = make(chan struct{}, w.subscriber.BufferSize())
	w.concurrencySem = make(chan struct{}, w.subscriber.MaxConcurrency())

	output := make(chan processResult)

	transform := func(msg Message) processResult {
		if err := w.acquireConcurrency(); err != nil {
			return processResult{ref: msg.Ref, ok: false}
		}
		defer w.releaseConcurrency()
		err := w.processMessage(w.ctx, msg)
		return processResult{ref: msg.Ref, ok: err == nil}
	}

	grouped := newGroupedProcessor(w.groupKey, transform)

	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.committer(w.ctx, output)
	}()

	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		grouped.run(output)
	}()

	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.pollLoop(w.ctx, grouped)
	}()
}

func (w *runningWorker) groupKey(msg Message) string {
	if w.subscriber.IgnoreOrdering() {
		return msg.Ref.ID().String()
	}
	return msg.Ref.Key().String()
}

func (w *runningWorker) pollLoop(ctx context.Context, grouped *groupedProcessor) {
	defer grouped.done()
	for {
		if ctx.Err() != nil {
			return
		}
		messages, err := w.poll(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			_ = w.subscriber.PollTimeout().Delay(ctx, 1)
			continue
		}
		for _, msg := range messages {
			if err := w.acquireBuffer(ctx); err != nil {
				return
			}
			grouped.process(msg)
		}
	}
}

func (w *runningWorker) poll(ctx context.Context) ([]Message, error) {
	wc := w.wc()
	execution := PollFunc(func(ctx context.Context, wc WorkerContext) ([]Message, error) {
		return w.client.Poll(ctx)
	})
	mws := w.mws()
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i].Poll != nil {
			execution = mws[i].Poll(execution)
		}
	}
	return execution(ctx, wc)
}

// --- grouped processor (per-key ordering) ---

type groupedProcessor struct {
	keyFunc   func(Message) string
	transform func(Message) processResult
	input     chan Message
	mu        sync.Mutex
	groups    map[string]*group
}

func newGroupedProcessor(keyFunc func(Message) string, transform func(Message) processResult) *groupedProcessor {
	return &groupedProcessor{
		keyFunc:   keyFunc,
		transform: transform,
		input:     make(chan Message),
		groups:    make(map[string]*group),
	}
}

func (p *groupedProcessor) process(msg Message) { p.input <- msg }

func (p *groupedProcessor) done() { close(p.input) }

// run routes messages to per-key groups, closes groups on drain, and closes
// output when all groups finish.
func (p *groupedProcessor) run(output chan<- processResult) {
	for msg := range p.input {
		key := p.keyFunc(msg)
		g := p.group(key, output)
		g.send(msg)
	}
	p.mu.Lock()
	for _, g := range p.groups {
		close(g.ch)
	}
	p.mu.Unlock()
	for _, g := range p.groups {
		<-g.done
	}
	close(output)
}

func (p *groupedProcessor) group(key string, output chan<- processResult) *group {
	p.mu.Lock()
	defer p.mu.Unlock()
	g := p.groups[key]
	if g == nil {
		g = newGroup(p.transform, output)
		p.groups[key] = g
	}
	return g
}

type group struct {
	ch   chan Message
	done chan struct{}
}

func newGroup(transform func(Message) processResult, output chan<- processResult) *group {
	g := &group{ch: make(chan Message), done: make(chan struct{})}
	go func() {
		defer close(g.done)
		for msg := range g.ch {
			output <- transform(msg)
		}
	}()
	return g
}

func (g *group) send(msg Message) { g.ch <- msg }

// --- processor ---

func (w *runningWorker) processMessage(ctx context.Context, msg Message) error {
	return w.processWithCounter(ctx, msg, NewMessageErrorCounter())
}

func (w *runningWorker) processWithCounter(ctx context.Context, msg Message, counter MessageErrorCounter) error {
	expired, err := w.client.HasExpired(ctx, msg.Ref)
	if err != nil {
		return err
	}
	if expired {
		return fmt.Errorf("message with id %s and key %s has expired", msg.Ref.ID(), msg.Ref.Key())
	}

	if err := w.handleMessage(ctx, msg, counter); err == nil {
		return nil
	} else {
		if herr := w.handleError(ctx, msg, err, counter); herr == nil {
			return nil
		} else {
			if w.ctx.Err() != nil {
				return herr
			}
			return w.processWithCounter(ctx, msg, counter.Inc(herr))
		}
	}
}

func (w *runningWorker) handleMessage(ctx context.Context, msg Message, counter MessageErrorCounter) error {
	wc := w.wc()
	execution := ProcessingFunc(func(ctx context.Context, wc WorkerContext, msg Message, counter MessageErrorCounter) error {
		return w.withProcessTimeout(ctx, func(ctx context.Context) error {
			decorated, err := w.decorateMessage(ctx, msg)
			if err != nil {
				return err
			}
			return w.subscriber.Handler().Handle(ctx, decorated)
		})
	})
	mws := w.mws()
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i].Processing != nil {
			execution = mws[i].Processing(execution)
		}
	}
	return execution(ctx, wc, msg, counter)
}

func (w *runningWorker) decorateMessage(ctx context.Context, msg Message) (Message, error) {
	execution := MessageFunc(func(ctx context.Context, endpoint Endpoint, msg Message) (Message, error) {
		return msg, nil
	})
	mws := w.subscriber.MessageMiddlewares()
	for i := len(mws) - 1; i >= 0; i-- {
		execution = mws[i](execution)
	}
	return execution(ctx, w.subscriber.Endpoint(), msg)
}

func (w *runningWorker) handleError(ctx context.Context, msg Message, err error, counter MessageErrorCounter) error {
	errorCount := counter.IncAndGet(err)
	handler := w.subscriber.ErrorHandlerRegistry().Find(ctx, err, errorCount)

	handleErr := w.withProcessTimeout(ctx, func(ctx context.Context) error {
		return handler.Handle(ctx, msg, err, errorCount)
	})
	if handleErr != nil {
		if handler.WaitBeforeRetry() != nil {
			_ = handler.WaitBeforeRetry().Delay(ctx, errorCount)
		}
		return handleErr
	}
	return nil
}

func (w *runningWorker) withProcessTimeout(ctx context.Context, fn func(context.Context) error) error {
	if w.subscriber.ProcessTimeout() == nil {
		return fn(ctx)
	}
	tctx, cancel := context.WithTimeout(ctx, w.subscriber.ProcessTimeout().Retrieve(1))
	defer cancel()
	return fn(tctx)
}

func (w *runningWorker) acquireConcurrency() error {
	wc := w.wc()
	execution := AcquireFunc(func(ctx context.Context, wc WorkerContext) error {
		return acquire(ctx, w.concurrencySem)
	})
	mws := w.mws()
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i].AcquireConcurrency != nil {
			execution = mws[i].AcquireConcurrency(execution)
		}
	}
	return execution(w.ctx, wc)
}

func (w *runningWorker) releaseConcurrency() {
	wc := w.wc()
	execution := AcquireFunc(func(ctx context.Context, wc WorkerContext) error {
		release(w.concurrencySem)
		return nil
	})
	mws := w.mws()
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i].ReleaseConcurrency != nil {
			execution = mws[i].ReleaseConcurrency(execution)
		}
	}
	_ = execution(w.ctx, wc)
}

func (w *runningWorker) acquireBuffer(ctx context.Context) error {
	wc := w.wc()
	execution := AcquireFunc(func(ctx context.Context, wc WorkerContext) error {
		return acquire(ctx, w.bufferSem)
	})
	mws := w.mws()
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i].AcquireBuffer != nil {
			execution = mws[i].AcquireBuffer(execution)
		}
	}
	return execution(ctx, wc)
}

func (w *runningWorker) releaseBuffer() {
	wc := w.wc()
	execution := AcquireFunc(func(ctx context.Context, wc WorkerContext) error {
		release(w.bufferSem)
		return nil
	})
	mws := w.mws()
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i].ReleaseBuffer != nil {
			execution = mws[i].ReleaseBuffer(execution)
		}
	}
	_ = execution(w.ctx, wc)
}

// --- committer ---

func (w *runningWorker) committer(ctx context.Context, output <-chan processResult) {
	ticker := time.NewTicker(w.subscriber.CommitInterval().InitialDelay())
	defer ticker.Stop()

	var pending []processResult
	flush := func() {
		refs := make([]MessageReference, 0, len(pending))
		for _, r := range pending {
			if r.ok {
				refs = append(refs, r.ref)
			}
		}
		w.commit(ctx, refs)
		for range pending {
			w.releaseBuffer()
		}
		pending = pending[:0]
	}

	for {
		select {
		case r, ok := <-output:
			if !ok {
				flush()
				return
			}
			pending = append(pending, r)
		case <-ticker.C:
			flush()
		}
	}
}

// commit filters expired refs, chunks by MaxCommitSize, commits (parallel when
// allowed) and retries failed refs after commitInterval.
func (w *runningWorker) commit(ctx context.Context, refs []MessageReference) {
	if len(refs) == 0 {
		return
	}
	validRefs := w.filterExpired(ctx, refs)
	policy := w.subscriber.ClientFactory().Policy()

	var result MessageBatchResult
	if len(validRefs) > policy.MaxCommitSize {
		chunks := chunkRefs(validRefs, policy.MaxCommitSize)
		if policy.AllowParallelCommit {
			var mu sync.Mutex
			var g errgroup.Group
			for _, chunk := range chunks {
				chunk := chunk
				g.Go(func() error {
					r := w.commitChunk(ctx, chunk)
					mu.Lock()
					result = result.Merge(r)
					mu.Unlock()
					return nil
				})
			}
			_ = g.Wait()
		} else {
			for _, chunk := range chunks {
				result = result.Merge(w.commitChunk(ctx, chunk))
			}
		}
	} else {
		result = w.commitChunk(ctx, validRefs)
	}

	if len(result.Failed) > 0 && ctx.Err() == nil {
		_ = w.subscriber.CommitInterval().Delay(ctx, 1)
		failed := make([]MessageReference, 0, len(result.Failed))
		for _, f := range result.Failed {
			failed = append(failed, f.Ref)
		}
		w.commit(ctx, failed)
	}
}

func (w *runningWorker) commitChunk(ctx context.Context, chunk []MessageReference) MessageBatchResult {
	wc := w.wc()
	execution := CommitFunc(func(ctx context.Context, wc WorkerContext, refs []MessageReference) (MessageBatchResult, error) {
		return w.client.Commit(ctx, refs)
	})
	mws := w.mws()
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i].Commit != nil {
			execution = mws[i].Commit(execution)
		}
	}
	result, err := execution(ctx, wc, chunk)
	if err != nil {
		failed := make([]MessageError, len(chunk))
		for i, ref := range chunk {
			failed[i] = MessageError{Ref: ref, Err: err}
		}
		return MessageBatchResult{Failed: failed}
	}
	return result
}

func (w *runningWorker) filterExpired(ctx context.Context, refs []MessageReference) []MessageReference {
	valid := make([]MessageReference, 0, len(refs))
	for _, ref := range refs {
		expired, err := w.client.HasExpired(ctx, ref)
		if err != nil {
			valid = append(valid, ref) // unknown expiry: keep
			continue
		}
		if !expired {
			valid = append(valid, ref)
		}
	}
	return valid
}

func chunkRefs(refs []MessageReference, size int) [][]MessageReference {
	if size <= 0 {
		return [][]MessageReference{refs}
	}
	var chunks [][]MessageReference
	for i := 0; i < len(refs); i += size {
		end := i + size
		if end > len(refs) {
			end = len(refs)
		}
		chunks = append(chunks, refs[i:end])
	}
	return chunks
}

// --- semaphore helpers ---

func acquire(ctx context.Context, sem chan struct{}) error {
	select {
	case sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func release(sem chan struct{}) { <-sem }
