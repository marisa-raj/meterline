package event

// Envelope is the message published to Kafka: an event plus the tenant that
// authentication resolved. Consumers trust the tenant here, never the client.
type Envelope struct {
	TenantID string `json:"tenant_id"`
	Event
}
