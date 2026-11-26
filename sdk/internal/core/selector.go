package core

// Selector waits on several futures and channels at once. Unlike Go's
// select, which picks randomly, it always picks the ready case that became
// ready earliest in history, so replay makes the same choice every time.
type Selector interface {
	AddFuture(f Future, fn func(f Future)) Selector
	AddReceive(c ReceiveChannel, fn func(c ReceiveChannel, more bool)) Selector
	// Select blocks until a case is ready and runs its callback. A future
	// case fires at most once; a channel case fires whenever it has a value.
	Select(ctx Context)
	// HasPending reports whether a case is ready now.
	HasPending() bool
}

type selectCase struct {
	future  *future
	futFn   func(Future)
	used    bool
	channel *channel
	chFn    func(ReceiveChannel, bool)
}

type selector struct{ cases []*selectCase }

// NewSelector creates a selector.
func NewSelector(ctx Context) Selector { stateOf(ctx); return &selector{} }

func (s *selector) AddFuture(f Future, fn func(Future)) Selector {
	s.cases = append(s.cases, &selectCase{future: f.(*future), futFn: fn})
	return s
}

func (s *selector) AddReceive(c ReceiveChannel, fn func(ReceiveChannel, bool)) Selector {
	s.cases = append(s.cases, &selectCase{channel: c.(*channel), chFn: fn})
	return s
}

func (s *selector) ready() *selectCase {
	var best *selectCase
	bestSeq := int64(-1)
	for _, c := range s.cases {
		seq := int64(-1)
		switch {
		case c.future != nil && !c.used && c.future.ready:
			seq = c.future.readySeq
		case c.channel != nil:
			seq = c.channel.readySeq()
		}
		if seq >= 0 && (best == nil || seq < bestSeq) {
			best, bestSeq = c, seq
		}
	}
	return best
}

func (s *selector) HasPending() bool { return s.ready() != nil }

func (s *selector) Select(ctx Context) {
	st := stateOf(ctx)
	for {
		if c := s.ready(); c != nil {
			if c.future != nil {
				c.used = true
				c.futFn(c.future)
			} else {
				c.chFn(c.channel, !c.channel.closed || c.channel.Len() > 0)
			}
			return
		}
		st.co.yield()
	}
}
