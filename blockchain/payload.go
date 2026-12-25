package blockchain

import "github.com/apex-fusion/nexus/types"

// SetPayloadId sets the value of payloadId, using a write lock
func (b *Blockchain) SetPayloadId(payloadId string) {
	b.payloadIdMutex.Lock()
	defer b.payloadIdMutex.Unlock()

	b.payloadId = payloadId
}

// GetPayloadId gets the value of payloadId, using a read lock
func (b *Blockchain) GetPayloadId() string {
	b.payloadIdMutex.RLock()

	defer b.payloadIdMutex.RUnlock()
	return b.payloadId
}

// GetLatestPayloadHash returns the hash of the latest payload in the blockchain database
func (b *Blockchain) GetLatestPayloadHash() types.Hash {
	if b.Header().Number == 0 {
		return types.StringToHash(b.executionGenesisHash)
	}

	return b.Header().PayloadHash
}

// GetLatestPayloadTimestamp returns the timestamp of the latest payload in the blockchain database.
// It returns 0 when the database has no payload for the latest block (genesis)
func (b *Blockchain) GetLatestPayloadTimestamp() uint64 {
	header := b.Header()
	if header.Number == 0 {
		return 0
	}

	block, ok := b.GetBlockByHash(header.Hash, true)
	if !ok || block.ExecutionPayload == nil {
		return 0
	}

	return block.ExecutionPayload.Timestamp
}
