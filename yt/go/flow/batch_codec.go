package flow

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	"go.ytsaurus.tech/yt/go/flow/proto/companion"
	"go.ytsaurus.tech/yt/go/yterrors"
)

const (
	// The Go bus accepts up to 512 MiB per inbound part. Budget for the entire request.
	maxBatchRequestSize = 512 << 20
	// Matches NCompanion::MaxCompanionBatchRpcSize on the receiving worker.
	maxBatchResponseSize = 1 << 30
	// The worker stops retrying EErrorCode::CompanionBatchTooLarge.
	codeCompanionBatchTooLarge yterrors.ErrorCode = 3312

	// Match the worker's TBatchAttachmentBuilder block size. The Go bus writes each
	// part separately, so pack values small enough to fit two in a 64 KiB write.
	maxPackedPayloadSize = 32 << 10
	maxBlockSize         = 256 << 10
)

func checkBatchRequestSize(body []byte, attachments [][]byte) error {
	size := int64(len(body))
	for _, part := range attachments {
		size += int64(len(part))
	}
	if size > maxBatchRequestSize {
		return batchTooLarge(size, maxBatchRequestSize)
	}
	return nil
}

func batchTooLarge(size, limit int64) error {
	return yterrors.Err(codeCompanionBatchTooLarge, "Companion ProcessBatch RPC exceeds its size limit",
		yterrors.Attr("size", size), yterrors.Attr("limit", limit))
}

// proto.Unmarshal has already checked the required fields of each slice.
func attachmentBytes(parts [][]byte, ref *companion.TAttachmentSlice) (payload []byte, err error) {
	index := ref.GetAttachmentIndex()
	if uint64(index) >= uint64(len(parts)) || parts[index] == nil {
		return nil, fmt.Errorf("missing attachment %d", index)
	}
	part := parts[index]
	start := uint64(ref.GetOffset())
	end := start + uint64(ref.GetLength())
	if end > uint64(len(part)) {
		return nil, fmt.Errorf("attachment %d: range [%d,%d) exceeds %d bytes", index, start, end, len(part))
	}
	return part[start:end:end], nil
}

// The request is private to this call. Reuse its buffers in the ordinary row and state decoders.
func resolveBatchAttachments(req *companion.TReqProcessBatch, parts [][]byte) error {
	for _, msg := range req.GetMessages() {
		ref := msg.GetPayloadAttachment()
		if ref == nil {
			continue
		}
		if len(msg.GetMessage().GetPayload()) != 0 {
			return fmt.Errorf("message has both inline and attached payloads")
		}
		data, err := attachmentBytes(parts, ref)
		if err != nil {
			return err
		}
		msg.Message.Payload = data
		msg.PayloadAttachment = nil
	}
	for _, states := range [][]*companion.TState{req.InternalStates, req.ExternalStates, req.JoinedExternalStates} {
		for _, state := range states {
			for _, item := range state.GetStateItems() {
				if item.StateAttachment == nil {
					continue
				}
				if item.GetReset_() || item.State != nil {
					return fmt.Errorf("state %q: attached value conflicts with reset or inline value", state.GetName())
				}
				data, err := attachmentBytes(parts, item.StateAttachment)
				if err != nil {
					return err
				}
				item.State = data
				item.StateAttachment = nil
			}
		}
	}
	return nil
}

// Small messages and states share a block even across intervening large values.
type batchAttachments struct {
	parts      [][]byte
	blockIndex int
	remaining  int
}

// Packing concatenates payloads without padding. Only small values count
// towards the reservation for shared blocks.
func payloadSizes(data *companion.TResponseData) (total, packed int64) {
	add := func(size int) {
		total += int64(size)
		if size <= maxPackedPayloadSize {
			packed += int64(size)
		}
	}
	for _, group := range data.GetOutput() {
		for _, msg := range group.Messages {
			add(len(msg.Payload))
		}
	}
	for _, states := range [][]*companion.TState{data.GetInternalStates(), data.GetExternalStates()} {
		for _, state := range states {
			for _, item := range state.GetStateItems() {
				if !item.GetReset_() {
					add(len(item.State))
				}
			}
		}
	}
	return total, packed
}

func (a *batchAttachments) add(payload []byte) *companion.TAttachmentSlice {
	index, offset := len(a.parts), 0
	if len(payload) > maxPackedPayloadSize {
		a.parts = append(a.parts, payload)
	} else if a.blockIndex < 0 || len(a.parts[a.blockIndex])+len(payload) > maxBlockSize {
		a.blockIndex = index
		// Cap the original slice so append cannot overwrite a user-owned state buffer.
		a.parts = append(a.parts, payload[:len(payload):len(payload)])
	} else {
		index = a.blockIndex
		part := a.parts[index]
		offset = len(part)
		// Allocate once, only when a second value shares the block.
		if offset+len(payload) > cap(part) {
			buf := make([]byte, offset, min(maxBlockSize, offset+a.remaining))
			copy(buf, part)
			part = buf
		}
		a.parts[index] = append(part, payload...)
	}
	if len(payload) <= maxPackedPayloadSize {
		a.remaining -= len(payload)
	}
	return &companion.TAttachmentSlice{
		AttachmentIndex: proto.Uint32(uint32(index)),
		Offset:          proto.Uint32(uint32(offset)),
		Length:          proto.Uint32(uint32(len(payload))),
	}
}

func detachBatchPayloads(rsp *companion.TRspProcessBatch) (parts [][]byte, err error) {
	data := rsp.GetData()
	total, packed := payloadSizes(data)
	// Reject oversized payloads before allocating any shared blocks.
	if total > maxBatchResponseSize {
		return nil, batchTooLarge(total, maxBatchResponseSize)
	}
	attachments := batchAttachments{blockIndex: -1, remaining: int(packed)}
	for _, group := range data.GetOutput() {
		group.MessagePayloadAttachments = make([]*companion.TAttachmentSlice, len(group.Messages))
		for i, msg := range group.Messages {
			group.MessagePayloadAttachments[i] = attachments.add(msg.Payload)
			// TMessage.payload is required even when its bytes travel separately.
			msg.Payload = []byte{}
		}
	}
	for _, states := range [][]*companion.TState{data.GetInternalStates(), data.GetExternalStates()} {
		for _, state := range states {
			for _, item := range state.GetStateItems() {
				if !item.GetReset_() {
					item.StateAttachment = attachments.add(item.State)
					item.State = nil
				}
			}
		}
	}
	if size := total + int64(proto.Size(rsp)); size > maxBatchResponseSize {
		return nil, batchTooLarge(size, maxBatchResponseSize)
	}
	return attachments.parts, nil
}
