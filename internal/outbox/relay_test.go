package outbox

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWrapEvent(t *testing.T) {
	raw := []byte(`{"order_id":42,"total_cents":1000}`)
	wrapped, err := wrapEvent("order.created", raw)
	require.NoError(t, err)

	var env struct {
		EventType string         `json:"event_type"`
		Payload   map[string]any `json:"payload"`
	}
	require.NoError(t, json.Unmarshal(wrapped, &env))
	require.Equal(t, "order.created", env.EventType)
	require.EqualValues(t, 42, env.Payload["order_id"])
}
