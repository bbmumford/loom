/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package gossip

// G1Codec serialises and deserialises the body of a G1 exchange frame.
// swarm/gossip owns the [magic][length] framing; the codec owns everything
// inside so consumers can choose protobuf, JSON, CBOR, or a custom
// envelope that carries both records and ExchangeMeta piggyback data.
//
// The codec MUST round-trip without loss: DecodeExchange(EncodeExchange(r, m))
// yields an equivalent DecodedExchange. Errors from either direction
// are surfaced to the native G1 handler, which logs and skips the
// frame rather than tearing down the session.
type G1Codec interface {
	// EncodeExchange serialises records + meta into the G1 body.
	EncodeExchange(records [][]byte, meta *ExchangeMeta) ([]byte, error)

	// DecodeExchange extracts records, the peer's meta, and an
	// optional list of node IDs referenced by those records (for
	// liveness tracking via GossipResult.SeenNodeIDs). Unknown
	// fields must be tolerated so forward-compatible meta
	// additions don't break existing peers.
	DecodeExchange(body []byte) (DecodedExchange, error)
}

// DecodedExchange is the G1Codec's decoded view of an inbound G1
// frame body. SeenNodeIDs is optional — codecs that can't cheaply
// extract identity leave it nil and liveness falls back to coarser
// signals.
type DecodedExchange struct {
	Records     [][]byte
	Meta        *ExchangeMeta
	SeenNodeIDs []string
}
