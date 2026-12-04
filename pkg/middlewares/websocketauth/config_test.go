package websocketauth

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	ptypes "github.com/traefik/paerser/types"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
)

func TestWebSocketAuthSetDefaults(t *testing.T) {
	config := dynamic.WebSocketAuth{}
	config.SetDefaults()

	assert.Equal(t, ptypes.Duration(time.Minute), config.SessionTTL)
	assert.Equal(t, ptypes.Duration(10*time.Second), config.RevalidationInterval)
	assert.Nil(t, config.IdleTimeout)
}
