package config

// IsEnabled reports whether the publisher is enabled. A nil Enabled pointer
// means "default to enabled" (true); otherwise the pointed boolean wins.
func (p PublisherConfig) IsEnabled() bool { return p.Enabled == nil || *p.Enabled }

// IsEnabled reports whether the subscriber is enabled. A nil Enabled pointer
// means "default to enabled" (true); otherwise the pointed boolean wins.
func (s SubscriberConfig) IsEnabled() bool { return s.Enabled == nil || *s.Enabled }
