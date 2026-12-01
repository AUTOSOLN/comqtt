package packets

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	logMarkerPayload  = "BB826-PAYLOAD-MARKER"
	logMarkerPassword = "BB826-PASSWORD-MARKER"
	logMarkerWill     = "BB826-WILL-MARKER"
	logMarkerAuth     = "BB826-AUTH-MARKER"
	logMarkerUserProp = "BB826-USERPROP-MARKER"
	logMarkerCorrData = "BB826-CORRDATA-MARKER"
)

// logPacket logs pk through a JSON handler and returns the output line and the
// decoded "pk" group.
func logPacket(t *testing.T, pk any) (string, map[string]any) {
	t.Helper()
	buf := new(bytes.Buffer)
	slog.New(slog.NewJSONHandler(buf, nil)).Info("test", "pk", pk)

	var rec map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &rec))
	group, ok := rec["pk"].(map[string]any)
	require.True(t, ok, "pk should be logged as a group: %s", buf.String())
	return buf.String(), group
}

// assertNoSecret checks that neither the raw secret nor its base64 form is in out.
func assertNoSecret(t *testing.T, out string, secret []byte) {
	t.Helper()
	if len(secret) == 0 {
		return
	}
	assert.NotContains(t, out, string(secret))
	assert.NotContains(t, out, base64.StdEncoding.EncodeToString(secret))
}

func TestPacketLogValue_Publish_OmitsPayload(t *testing.T) {
	for _, qos := range []byte{0, 1, 2} {
		for _, size := range []int{0, 24, 10000} {
			t.Run(fmt.Sprintf("qos%d_%dbytes", qos, size), func(t *testing.T) {
				payload := []byte(strings.Repeat(logMarkerPayload, size/len(logMarkerPayload)+1))[:size]
				pk := Packet{
					FixedHeader:     FixedHeader{Type: Publish, Qos: qos, Retain: true},
					TopicName:       "a/b/c",
					Payload:         payload,
					PacketID:        7,
					ProtocolVersion: 4,
				}

				out, group := logPacket(t, pk)

				assertNoSecret(t, out, payload)
				if size > 0 {
					assert.NotContains(t, out, logMarkerPayload)
				}
				assert.Equal(t, "Publish", group["type"])
				assert.Equal(t, "a/b/c", group["topic"])
				assert.EqualValues(t, size, group["payloadBytes"])
				assert.EqualValues(t, qos, group["qos"])
				assert.Equal(t, true, group["retain"])
				assert.EqualValues(t, 7, group["packetId"])
				assert.Less(t, len(out), 400, "log line should not grow with the payload")
			})
		}
	}
}

func TestPacketLogValue_Publish_PointerOmitsPayload(t *testing.T) {
	pk := &Packet{
		FixedHeader: FixedHeader{Type: Publish, Qos: 1},
		TopicName:   "a/b",
		Payload:     []byte(logMarkerPayload),
	}

	out, group := logPacket(t, pk)

	assertNoSecret(t, out, pk.Payload)
	assert.EqualValues(t, len(logMarkerPayload), group["payloadBytes"])
}

func TestPacketLogValue_Connect_OmitsSecrets(t *testing.T) {
	pk := Packet{
		FixedHeader:     FixedHeader{Type: Connect},
		ProtocolVersion: 5,
		Connect: ConnectParams{
			ClientIdentifier: "client-1",
			Username:         []byte("user-1"),
			UsernameFlag:     true,
			Password:         []byte(logMarkerPassword),
			PasswordFlag:     true,
			WillFlag:         true,
			WillTopic:        "will/topic",
			WillQos:          1,
			WillPayload:      []byte(logMarkerWill),
			WillProperties: Properties{
				CorrelationData: []byte(logMarkerCorrData),
				User:            []UserProperty{{Key: "k", Val: logMarkerUserProp}},
			},
		},
		Properties: Properties{
			AuthenticationMethod: "SCRAM",
			AuthenticationData:   []byte(logMarkerAuth),
		},
	}

	out, group := logPacket(t, pk)

	assertNoSecret(t, out, []byte(logMarkerPassword))
	assertNoSecret(t, out, []byte(logMarkerWill))
	assertNoSecret(t, out, []byte(logMarkerAuth))
	assertNoSecret(t, out, []byte(logMarkerCorrData))
	assert.NotContains(t, out, logMarkerUserProp)
	assert.Equal(t, "Connect", group["type"])
	assert.Equal(t, "client-1", group["clientId"])
	assert.Equal(t, "user-1", group["username"])
	assert.Equal(t, true, group["passwordFlag"])
	assert.Equal(t, true, group["willFlag"])
	assert.Equal(t, "will/topic", group["willTopic"])
	assert.EqualValues(t, 1, group["willQos"])
	assert.EqualValues(t, 5, group["protocolVersion"])
}

func TestPacketLogValue_Subscribe_LogsFilters(t *testing.T) {
	pk := Packet{
		FixedHeader: FixedHeader{Type: Subscribe},
		PacketID:    3,
		Filters:     Subscriptions{{Filter: "a/#"}, {Filter: "b/+"}},
	}

	_, group := logPacket(t, pk)

	assert.Equal(t, []any{"a/#", "b/+"}, group["filters"])
	assert.EqualValues(t, 3, group["packetId"])
}

func TestPacketLogValue_AllTypes_OmitProperties(t *testing.T) {
	for typ, cases := range TPacketData {
		for _, tc := range cases {
			if tc.Packet == nil {
				continue
			}
			t.Run(fmt.Sprintf("%s/%s", PacketNames[typ], tc.Desc), func(t *testing.T) {
				pk := *tc.Packet
				pk.Properties.User = []UserProperty{{Key: "k", Val: logMarkerUserProp}}
				pk.Properties.CorrelationData = []byte(logMarkerCorrData)
				pk.Properties.AuthenticationData = []byte(logMarkerAuth)
				pk.Payload = []byte(logMarkerPayload)
				pk.Connect.Password = []byte(logMarkerPassword)
				pk.Connect.WillPayload = []byte(logMarkerWill)

				out, group := logPacket(t, pk)

				assert.NotContains(t, out, logMarkerUserProp)
				assertNoSecret(t, out, []byte(logMarkerCorrData))
				assertNoSecret(t, out, []byte(logMarkerAuth))
				assertNoSecret(t, out, []byte(logMarkerPayload))
				assertNoSecret(t, out, []byte(logMarkerPassword))
				assertNoSecret(t, out, []byte(logMarkerWill))
				assert.Equal(t, PacketNames[pk.FixedHeader.Type], group["type"])
			})
		}
	}
}
