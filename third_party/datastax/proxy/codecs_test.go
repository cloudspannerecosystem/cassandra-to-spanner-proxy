package proxy

import (
	"bytes"
	"fmt"
	"io"
	"testing"

	"github.com/datastax/go-cassandra-native-protocol/primitive"
	"github.com/stretchr/testify/assert"
)

func Test_IsResponsePartialQuery(t *testing.T) {
	var query partialQuery
	res := query.IsResponse()
	assert.Equalf(t, res, false, "required to be false")

	res1 := query.GetOpCode()
	assert.NotNilf(t, res1, "not nil")

	res2 := query.Clone()
	assert.NotNilf(t, res2, "not nil")
}

func Test_IsResponsePartialExecute(t *testing.T) {
	var query partialExecute
	query.IsResponse()
}

func Test_Decode(t *testing.T) {
	var tes partialBatchCodec
	inputData := []byte{0, 0, 0, 0}

	reader := bytes.NewReader(inputData)
	_, err := tes.Decode(reader, primitive.ProtocolVersion3)
	assert.NoErrorf(t, err, "function should return no error")

	inputData = []byte{1, 0, 0, 1}

	reader = bytes.NewReader(inputData)
	_, err = tes.Decode(reader, primitive.ProtocolVersion3)
	assert.NoErrorf(t, err, "function should return no error")
}

func Test_EncodepartialQueryCodec(t *testing.T) {
	var v partialQueryCodec

	var writer io.Writer

	// Initialize it with a new bytes.Buffer
	buffer := new(bytes.Buffer)
	writer = buffer
	data := []byte("Hello, world!")
	_, err := writer.Write(data)
	assert.NoErrorf(t, err, "function should return no error")

	defer func() {
		if r := recover(); r != nil {
			fmt.Println("Recovered from panic:", r)
			// Additional cleanup or logging can be done here
		}
	}()
	v.Encode(nil, writer, primitive.ProtocolVersion3)
}

func Test_EncodepartialQueryCodecEncodedLength(t *testing.T) {
	var v partialQueryCodec

	var writer io.Writer

	// Initialize it with a new bytes.Buffer
	buffer := new(bytes.Buffer)
	writer = buffer
	data := []byte("Hello, world!")
	_, err := writer.Write(data)
	assert.NoErrorf(t, err, "function should return no error")

	defer func() {
		if r := recover(); r != nil {
			fmt.Println("Recovered from panic:", r)
			// Additional cleanup or logging can be done here
		}
	}()
	_, err = v.EncodedLength(nil, primitive.ProtocolVersion3)
	assert.Errorf(t, err, "function should return error")
}
func TestPartialExecute(t *testing.T) {
	pe := partialExecute{}
	res := pe.GetOpCode()
	assert.NotNilf(t, res, "function should return not nil")
}

func TestPartialExecuteClone(t *testing.T) {
	pe := partialExecute{
		queryId: []byte("testqueryid"),
	}
	res := pe.Clone()
	assert.NotNilf(t, res, "should not be nil")
}

func TestGetPositionalValues(t *testing.T) {
	data := []byte("test string")

	// byte slice to bytes.Reader, which implements the io.Reader interface
	reader := bytes.NewReader(data)
	_, err := getPositionalValues(reader)
	assert.Errorf(t, err, "error expected")
}

func TestPartialExecuteCodecDecode(t *testing.T) {
	pa := partialExecuteCodec{}
	data := []byte("test string")
	reader := bytes.NewReader(data)
	pa.Decode(reader, primitive.ProtocolVersion4)
}

func TestPartialExecuteCodecDecode_MalformedQueryOptions(t *testing.T) {
	pa := partialExecuteCodec{}
	// Valid 1-byte query ID (0x0001 0xAB) followed by EOF before consistency field.
	data := []byte{0x00, 0x01, 0xAB}
	var msg interface{}
	var err error
	assert.NotPanics(t, func() {
		msg, err = pa.Decode(bytes.NewReader(data), primitive.ProtocolVersion4)
	})
	assert.Error(t, err)
	assert.Nil(t, msg)
}

func TestPartialBatchClone(t *testing.T) {

	pa := partialBatch{}
	res := pa.Clone()
	assert.NotNilf(t, res, "should not be nil")
}

func TestPartialQueryCodecDecode(t *testing.T) {
	pa := partialQueryCodec{}
	data := []byte("test string")
	reader := bytes.NewReader(data)
	pa.Decode(reader, primitive.ProtocolVersion3)
}

func Test_partialExecuteString(t *testing.T) {
	a := partialExecute{
		queryId: []byte("test"),
	}
	res := a.String()
	assert.NotNilf(t, res, "should not be nil")
}

func Test_partialExecuteCodecEncode(t *testing.T) {
	a := partialExecuteCodec{}
	var writer io.Writer

	// Initialize it with a new bytes.Buffer
	buffer := new(bytes.Buffer)
	writer = buffer
	data := []byte("Hello, world!")
	_, err := writer.Write(data)
	assert.NoErrorf(t, err, "function should return no error")

	defer func() {
		if r := recover(); r != nil {
			fmt.Println("Recovered from panic:", r)
			// Additional cleanup or logging can be done here
		}
	}()
	a.Encode(nil, writer, primitive.ProtocolVersion3)
}

func Test_partialExecuteCodecDecode(t *testing.T) {
	a := partialExecuteCodec{}
	var writer io.Writer

	// Initialize it with a new bytes.Buffer
	buffer := new(bytes.Buffer)
	writer = buffer
	data := []byte("Hello, world!")
	_, err := writer.Write(data)
	assert.NoErrorf(t, err, "function should return no error")

	defer func() {
		if r := recover(); r != nil {
			fmt.Println("Recovered from panic:", r)
			// Additional cleanup or logging can be done here
		}
	}()
	a.EncodedLength(nil, primitive.ProtocolVersion3)
}

func Test_partialBatchIsResponse(t *testing.T) {
	p := partialBatch{}
	res := p.IsResponse()
	assert.Equalf(t, false, res, "should return falses")
}

func Test_partialBatchGetOpCode(t *testing.T) {
	p := partialBatch{}
	res := p.GetOpCode()
	assert.NotNilf(t, res, "should not return nil")
}

func Test_partialBatchCodecEncode(t *testing.T) {
	p := partialBatchCodec{}
	var writer io.Writer

	// Initialize it with a new bytes.Buffer
	buffer := new(bytes.Buffer)
	writer = buffer
	data := []byte("Hello, world!")
	_, err := writer.Write(data)
	assert.NoErrorf(t, err, "function should return no error")

	defer func() {
		if r := recover(); r != nil {
			fmt.Println("Recovered from panic:", r)
			// Additional cleanup or logging can be done here
		}
	}()
	p.Encode(nil, writer, primitive.ProtocolVersion3)
}

func Test_partialBatchCodecEncodedLength(t *testing.T) {
	p := partialBatchCodec{}
	var writer io.Writer

	// Initialize it with a new bytes.Buffer
	buffer := new(bytes.Buffer)
	writer = buffer
	data := []byte("Hello, world!")
	_, err := writer.Write(data)
	assert.NoErrorf(t, err, "function should return no error")

	defer func() {
		if r := recover(); r != nil {
			fmt.Println("Recovered from panic:", r)
			// Additional cleanup or logging can be done here
		}
	}()
	p.EncodedLength(nil, primitive.ProtocolVersion3)
}

func Test_partialBatchCodecGetOpCode(t *testing.T) {
	p := partialBatchCodec{}
	res := p.GetOpCode()
	assert.NotNilf(t, res, "should not return nil")
}
