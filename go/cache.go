package zstar

import (
	"container/list"
	"sync"
)

type cachedPage struct {
	index   int
	entries []*member
	cost    uint64
}

type pageCache struct {
	mu    sync.Mutex
	pages map[int]*list.Element
	order list.List
	used  uint64
}

func pageValue(e *list.Element) cachedPage {
	p, ok := e.Value.(cachedPage)
	if !ok {
		panic("invalid internal cache entry")
	}
	return p
}

func (c *pageCache) get(i int) []*member {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.pages[i]; e != nil {
		c.order.MoveToFront(e)
		return pageValue(e).entries
	}
	return nil
}

func (c *pageCache) put(p cachedPage, budget uint64) {
	if p.cost > budget {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pages == nil {
		c.pages = make(map[int]*list.Element)
	}
	if c.pages[p.index] != nil {
		return // A concurrent lookup populated this page first.
	}
	for budget-c.used < p.cost {
		e := c.order.Back()
		old := pageValue(e)
		c.order.Remove(e)
		delete(c.pages, old.index)
		c.used -= old.cost
	}
	c.pages[p.index] = c.order.PushFront(p)
	c.used += p.cost
}

type frameID struct {
	offset, size uint64
}

const maxRetainedInput = 128 << 10

type decodedFrame struct {
	id    frameID
	input []byte
	raw   []byte
	refs  int // one per cursor plus one if cached, guarded by frameCache.mu
}

// Buffers returned here are no longer indexed or pinned. Never retain
// outsized frames, or expose an earlier archive's input to a ReaderAt.
var frameBuffers sync.Pool

func (f *decodedFrame) recycle() {
	if f != nil && cap(f.raw) <= defaultFrameSize && cap(f.input) <= 2*defaultFrameSize {
		clear(f.input[:cap(f.input)])
		frameBuffers.Put(f)
	}
}

// drop returns the buffer for private reuse only after its final owner
// has let go. The caller holds frameCache.mu.
func (f *decodedFrame) drop() *decodedFrame {
	if f != nil {
		f.refs--
		if f.refs == 0 {
			return f
		}
	}
	return nil
}

// A frame can be selected repeatedly with different bounds. Always verify
// the entire selection before copying even one byte.
func (f *decodedFrame) read(x Extent, dst []byte, off uint64) error {
	end := x.Offset + x.Length
	if end > uint64(len(f.raw)) {
		return problem(ErrMalformedMetadata, "extent exceeds decoded frame")
	}
	copy(dst, f.raw[x.Offset+off:end])
	return nil
}

// Share verified frames across file handles and independent positional reads.
// An open cursor can pin its last frame even when sharing is disabled.
type frameCache struct {
	mu     sync.RWMutex // also guards each cursor's last frame
	recent [4]*decodedFrame
}

func (c *frameCache) get(id frameID) *decodedFrame {
	for i, frame := range c.recent {
		if frame == nil {
			break
		}
		if frame.id == id {
			copy(c.recent[1:], c.recent[:i])
			c.recent[0] = frame
			return frame
		}
	}
	return nil
}

func (c *frameCache) put(f *decodedFrame, limit int64) *decodedFrame {
	if int64(cap(f.raw)) > limit || c.get(f.id) != nil {
		return nil
	}
	if cap(f.input) > maxRetainedInput {
		f.input = nil
	}
	old := c.recent[len(c.recent)-1]
	copy(c.recent[1:], c.recent[:])
	c.recent[0] = f
	f.refs++
	return old.drop()
}
