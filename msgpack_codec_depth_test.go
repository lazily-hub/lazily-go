package lazily

import (
	"bytes"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func unknownField(value []byte) []byte {
	return append(append(knownField([]byte{0x07}), 0xa1, 'x'), value...)
}

func knownField(value []byte) []byte {
	frame := append([]byte{0x81, 0xad}, "ResyncRequest"...)
	frame = append(append(frame, 0x82, 0xaa), "from_epoch"...)
	return append(frame, value...)
}

func TestDeepWalkFrames(t *testing.T) {
	const depth = 1000000
	arrays := append(bytes.Repeat([]byte{0x91}, depth), 5)
	refuse := func(name string, frame []byte, decode func([]byte) (IpcMessage, error)) {
		// Both decoders recurse up to msgpackMaxDepth, and no further.
		limitedStack(t, 16<<20, name, func(t *testing.T) {
			if message, err := decode(frame); err == nil {
				t.Fatalf("decoded %v", message)
			}
		})
	}
	refuse("msgpack arrays", arrays, DecodeIpcMessageMsgpack)
	refuse("msgpack maps", append(bytes.Repeat([]byte{0x81, 0xa1, 'a'}, depth), 5), DecodeIpcMessageMsgpack)
	refuse("msgpack unknown field", unknownField(arrays), DecodeIpcMessageMsgpack)
	refuse("json arrays", bytes.Repeat([]byte("["), depth), DecodeIpcMessageJSON)
	refuse("json objects", bytes.Repeat([]byte(`{"a":`), depth), DecodeIpcMessageJSON)

	// The limit is the one the json package applies to the same tree.
	for _, inner := range []int{msgpackMaxDepth - 2, msgpackMaxDepth - 1} {
		msgpack := unknownField(append(bytes.Repeat([]byte{0x91}, inner), 5))
		text := `{"ResyncRequest":{"from_epoch":7,"x":` + strings.Repeat("[", inner) + "5" + strings.Repeat("]", inner) + "}}"
		_, msgpackErr := DecodeIpcMessageMsgpack(msgpack)
		_, jsonErr := DecodeIpcMessageJSON([]byte(text))
		if (msgpackErr == nil) != (inner == msgpackMaxDepth-2) || (jsonErr == nil) != (msgpackErr == nil) {
			t.Errorf("%d levels: msgpack %v, json %v", inner+2, msgpackErr, jsonErr)
		}
	}
}

func TestMsgpackLengthPrefixDoesNotAllocate(t *testing.T) {
	frames := [][]byte{
		bytes.Repeat([]byte{0xdc, 0xff, 0xff}, 20000),
		bytes.Repeat([]byte{0xde, 0xff, 0xff, 0xa1, 'a'}, 9000),
	}
	for _, tag := range []byte{0xdf, 0xdd, 0xdb, 0xc6} {
		prefix := []byte{tag, 0xff, 0xff, 0xff, 0xff}
		frames = append(frames, prefix, knownField(prefix), unknownField(prefix))
	}
	for _, frame := range frames {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		if _, err := DecodeIpcMessageMsgpack(frame); err == nil {
			t.Error("decoded a truncated frame")
		}
		runtime.ReadMemStats(&after)
		if used := after.TotalAlloc - before.TotalAlloc; used > 64<<20 {
			t.Errorf("a frame of %d bytes allocated %d MB", len(frame), used>>20)
		}
	}
}

func TestMsgpackKeepsEveryWideNumber(t *testing.T) {
	message := IpcMessageDelta{Value: Delta{BaseEpoch: 300, Epoch: 301}}
	for _, node := range []NodeId{200, 201, 40000, 40001, 70000, 70001, 1099511627776, 202} {
		message.Value.Ops = append(message.Value.Ops, DeltaOpInvalidate{Node: node})
	}
	frame, err := EncodeIpcMessageMsgpack(message)
	if err != nil {
		t.Fatal(err)
	}
	if decoded, err := DecodeIpcMessageMsgpack(frame); err != nil || !reflect.DeepEqual(decoded, message) {
		t.Fatalf("decoded %v, %v", decoded, err)
	}
}
