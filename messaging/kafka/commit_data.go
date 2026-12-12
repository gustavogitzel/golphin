package kafka

// KafkaMessageCommitData holds the pending and ready-to-commit references for a
// partition during a commit pass.
type KafkaMessageCommitData struct {
	PendingCommit []KafkaMessageReference
	ReadyToCommit []KafkaMessageReference
}

// EmptyKafkaMessageCommitData returns an empty KafkaMessageCommitData.
func EmptyKafkaMessageCommitData() KafkaMessageCommitData {
	return KafkaMessageCommitData{}
}

func (d KafkaMessageCommitData) addPendingCommit(ref KafkaMessageReference) KafkaMessageCommitData {
	d.PendingCommit = append(d.PendingCommit, ref)
	return d
}

func (d KafkaMessageCommitData) addReadyToCommit(ref KafkaMessageReference) KafkaMessageCommitData {
	d.ReadyToCommit = append(d.ReadyToCommit, ref)
	return d
}
