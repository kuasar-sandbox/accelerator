package bundle

import (
	"bufio"
	"encoding/binary"
	"math"
)

// The Bundle profile fixes the representation of ZIP64 fields. Go 1.27's
// archive/zip emits only overflowing fields, which older Bundle readers reject.
// Stream Store entries and retain only the bounded central directory.
func writeLocalHeader(dst *bufio.Writer, name string, entry writtenEntry) error {
	var h [zipLocalHeaderFixedSize]byte
	copy(h[:], zipLocalHeaderMagic[:])
	le := binary.LittleEndian
	le.PutUint16(h[4:], 45)
	le.PutUint32(h[14:], entry.crc32)
	le.PutUint32(h[18:], entry.size)
	le.PutUint32(h[22:], entry.size)
	le.PutUint16(h[26:], uint16(len(name)))
	if _, err := dst.Write(h[:]); err != nil {
		return err
	}
	_, err := dst.WriteString(name)
	return err
}

func appendCentralHeader(dst []byte, name string, entry writtenEntry) []byte {
	const fixed = 46
	extra := 0
	size, offset := entry.size, uint32(entry.headerOffset)
	if entry.headerOffset >= math.MaxUint32 {
		extra = 28
		size, offset = math.MaxUint32, math.MaxUint32
	}
	start := len(dst)
	dst = append(dst, make([]byte, fixed+len(name)+extra)...)
	h := dst[start:]
	copy(h, zipDirectoryMagic[:])
	le := binary.LittleEndian
	le.PutUint16(h[4:], 45)
	le.PutUint16(h[6:], 45)
	le.PutUint32(h[16:], entry.crc32)
	le.PutUint32(h[20:], size)
	le.PutUint32(h[24:], size)
	le.PutUint16(h[28:], uint16(len(name)))
	le.PutUint16(h[30:], uint16(extra))
	le.PutUint32(h[42:], offset)
	copy(h[fixed:], name)
	if extra != 0 {
		x := h[fixed+len(name):]
		le.PutUint16(x, 1)
		le.PutUint16(x[2:], 24)
		le.PutUint64(x[4:], uint64(entry.size))
		le.PutUint64(x[12:], uint64(entry.size))
		le.PutUint64(x[20:], entry.headerOffset)
	}
	return dst
}

func appendDirectoryEnd(dst []byte, count, size, offset uint64) []byte {
	le := binary.LittleEndian
	if count >= math.MaxUint16 || size >= math.MaxUint32 || offset >= math.MaxUint32 {
		var tail [56 + 20]byte
		copy(tail[:], zipDirectory64Magic[:])
		le.PutUint64(tail[4:], 44)
		le.PutUint16(tail[12:], 45)
		le.PutUint16(tail[14:], 45)
		le.PutUint64(tail[24:], count)
		le.PutUint64(tail[32:], count)
		le.PutUint64(tail[40:], size)
		le.PutUint64(tail[48:], offset)
		locator := tail[56:]
		copy(locator, zipDirectory64LocatorMagic[:])
		le.PutUint64(locator[8:], offset+size)
		le.PutUint32(locator[16:], 1)
		dst = append(dst, tail[:]...)
		count, size, offset = math.MaxUint16, math.MaxUint32, math.MaxUint32
	}
	var end [22]byte
	copy(end[:], zipDirectoryEndMagic[:])
	le.PutUint16(end[8:], uint16(count))
	le.PutUint16(end[10:], uint16(count))
	le.PutUint32(end[12:], uint32(size))
	le.PutUint32(end[16:], uint32(offset))
	return append(dst, end[:]...)
}

func (w *Writer) finishDirectory() error {
	directory := appendDirectoryEnd(w.directory, uint64(w.entryCount), uint64(len(w.directory)), w.nextOffset)
	w.directory = nil
	if _, err := w.dst.Write(directory); err != nil {
		return err
	}
	return w.dst.Flush()
}
