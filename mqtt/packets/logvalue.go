package packets

import "log/slog"

// LogValue implements slog.LogValuer so that a Packet passed as a log attribute
// is written as a short allowlist of fields instead of the whole struct.
//
// It never writes Payload, Connect.Password, Connect.WillPayload, Properties or
// Connect.WillProperties: those can carry message contents, credentials,
// correlation data or authentication data (BB-826). Because it is an allowlist,
// a field added to Packet later stays out of the log until it is added here.
func (pk Packet) LogValue() slog.Value {
	attrs := make([]slog.Attr, 0, 12)
	attrs = append(attrs, slog.String("type", PacketNames[pk.FixedHeader.Type]))

	if pk.PacketID != 0 {
		attrs = append(attrs, slog.Int("packetId", int(pk.PacketID)))
	}

	switch pk.FixedHeader.Type {
	case Publish:
		attrs = append(attrs,
			slog.Int("qos", int(pk.FixedHeader.Qos)),
			slog.Bool("retain", pk.FixedHeader.Retain),
			slog.Bool("dup", pk.FixedHeader.Dup),
			slog.String("topic", pk.TopicName),
			slog.Int("payloadBytes", len(pk.Payload)),
		)
	case Connect:
		attrs = append(attrs,
			slog.String("clientId", pk.Connect.ClientIdentifier),
			slog.String("username", string(pk.Connect.Username)),
			slog.Bool("passwordFlag", pk.Connect.PasswordFlag),
			slog.Bool("willFlag", pk.Connect.WillFlag),
			slog.String("willTopic", pk.Connect.WillTopic),
			slog.Int("willQos", int(pk.Connect.WillQos)),
		)
	case Subscribe, Unsubscribe:
		filters := make([]string, len(pk.Filters))
		for i, f := range pk.Filters {
			filters[i] = f.Filter
		}
		attrs = append(attrs, slog.Any("filters", filters))
	}

	if pk.ReasonCode != 0 {
		attrs = append(attrs, slog.Int("reasonCode", int(pk.ReasonCode)))
	}

	attrs = append(attrs, slog.Int("protocolVersion", int(pk.ProtocolVersion)))

	return slog.GroupValue(attrs...)
}
