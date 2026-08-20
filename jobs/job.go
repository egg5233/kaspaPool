package jobs

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
	"math/big"

	"github.com/kaspanet/kaspad/app/appmessage"
	"github.com/kaspanet/kaspad/util/difficulty"
	"golang.org/x/crypto/blake2b"
)

type Job struct {
	DAAScore         uint64
	GetBlockTemplate appmessage.GetBlockTemplateResponseMessage
	JobId            int
	Header           []byte
	DMIndex          int
	Target           *big.Int
}

func NewJob(jobId int, rpcData appmessage.GetBlockTemplateResponseMessage, header []byte, dmIndex int) Job {
	return Job{
		GetBlockTemplate: rpcData,
		JobId:            jobId,
		Header:           header,
		DMIndex:          dmIndex,
		Target:           difficulty.CompactToBig(rpcData.Block.Header.Bits),
		DAAScore:         rpcData.Block.Header.DAAScore,
	}
}

// SerializeBlockHeader hashes the fixed parts of a template's header (with
// timestamp and nonce zeroed) into the 32-byte pre-PoW digest miners work on.
func SerializeBlockHeader(template appmessage.RPCBlock) ([]byte, error) {
	hasher, err := blake2b.New(32, []byte("BlockHash"))
	if err != nil {
		return nil, err
	}
	write16(hasher, uint16(template.Header.Version))
	write64(hasher, uint64(len(template.Header.Parents)))
	for _, v := range template.Header.Parents {
		write64(hasher, uint64(len(v.ParentHashes)))
		for _, hash := range v.ParentHashes {
			writeHexString(hasher, hash)
		}
	}
	writeHexString(hasher, template.Header.HashMerkleRoot)
	writeHexString(hasher, template.Header.AcceptedIDMerkleRoot)
	writeHexString(hasher, template.Header.UTXOCommitment)

	// pack the rest of the header at once
	data := struct {
		TS        uint64
		Bits      uint32
		Nonce     uint64
		DAAScore  uint64
		BlueScore uint64
	}{
		TS:        uint64(0),
		Bits:      uint32(template.Header.Bits),
		Nonce:     uint64(0),
		DAAScore:  uint64(template.Header.DAAScore),
		BlueScore: uint64(template.Header.BlueScore),
	}

	detailsBuff := &bytes.Buffer{}
	if err := binary.Write(detailsBuff, binary.LittleEndian, data); err != nil {
		return nil, err
	}
	hasher.Write(detailsBuff.Bytes())

	bw := template.Header.BlueWork
	padding := len(bw) + (len(bw) % 2)
	for {
		if len(bw) < padding {
			bw = "0" + bw
		} else {
			break
		}
	}
	hh, _ := hex.DecodeString(bw)
	write64(hasher, uint64(len(hh)))
	writeHexString(hasher, bw)
	writeHexString(hasher, template.Header.PruningPoint)

	return hasher.Sum(nil), nil
}

func GenerateAntJobHeader(headerData []byte) []uint64 {
	ids := []uint64{}
	ids = append(ids, uint64(binary.LittleEndian.Uint64(headerData[0:])))
	ids = append(ids, uint64(binary.LittleEndian.Uint64(headerData[8:])))
	ids = append(ids, uint64(binary.LittleEndian.Uint64(headerData[16:])))
	ids = append(ids, uint64(binary.LittleEndian.Uint64(headerData[24:])))

	final := []uint64{}
	for _, v := range ids {
		asHex := fmt.Sprintf("%x", v)
		bb := big.Int{}
		bb.SetString(asHex, 16)

		final = append(final, bb.Uint64())
	}
	return final
}

func GenerateAsicJobParams(headerData []byte, timestamp uint64) string {
	ids := []uint64{}
	timestampBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(timestampBytes, timestamp)
	ids = append(ids, uint64(binary.BigEndian.Uint64(headerData[0:])))
	ids = append(ids, uint64(binary.BigEndian.Uint64(headerData[8:])))
	ids = append(ids, uint64(binary.BigEndian.Uint64(headerData[16:])))
	ids = append(ids, uint64(binary.BigEndian.Uint64(headerData[24:])))
	ids = append(ids, uint64(binary.LittleEndian.Uint64(timestampBytes)))

	return fmt.Sprintf("%016x%016x%016x%016x%016x", ids[0], ids[1], ids[2], ids[3], ids[4])
}

func write16(hasher hash.Hash, val uint16) {
	intBuff := make([]byte, 2)
	binary.LittleEndian.PutUint16(intBuff, val)
	hasher.Write(intBuff)
}

func write64(hasher hash.Hash, val uint64) {
	intBuff := make([]byte, 8)
	binary.LittleEndian.PutUint64(intBuff, val)
	hasher.Write(intBuff)
}

func writeHexString(hasher hash.Hash, val string) {
	hexBw, _ := hex.DecodeString(val)
	hasher.Write([]byte(hexBw))
}
