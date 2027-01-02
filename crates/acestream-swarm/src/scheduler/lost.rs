//! Pieces a peer said it lacks with live message id 10, `LOST(piece)` (#962).
//!
//! An advertised window is only a range, so this remembers its holes for one peer. Nearly
//! every `LOST` names the oldest piece of the peer's window, which only moves the window, so
//! the list is usually empty. It is bounded whatever the peer sends.

/// Holes remembered per peer. A peer with more loses its oldest ones together with every
/// piece below them, so a full list never makes a refused piece requestable again.
pub(super) const MAX_LOST_PIECES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mark {
    /// The peer lacks the piece. A later HAVE for it clears this once.
    Missing,
    /// The peer said `LOST` and then HAVE, so it may be asked once more.
    Returned,
    /// `LOST` again after that HAVE: later HAVEs for the piece are ignored, so a peer that
    /// alternates the two messages cannot make us ask for the piece over and over.
    Refused,
}

#[derive(Debug, Default, Clone)]
pub(super) struct LostPieces {
    /// Sorted by piece.
    marks: Vec<(u64, Mark)>,
}

/// What the scheduler checks besides a peer's window. `()` is a pool without any lost piece,
/// the normal case, where the check compiles to nothing.
pub(super) trait Holes: Copy {
    fn lack(self, piece: u64) -> bool;
}

impl Holes for () {
    #[inline]
    fn lack(self, _piece: u64) -> bool {
        false
    }
}

impl Holes for Option<&LostPieces> {
    #[inline]
    fn lack(self, piece: u64) -> bool {
        self.is_some_and(|lost| lost.lacks(piece))
    }
}

impl LostPieces {
    pub(super) fn lacks(&self, piece: u64) -> bool {
        self.find(piece)
            .is_ok_and(|at| self.marks[at].1 != Mark::Returned)
    }

    fn find(&self, piece: u64) -> Result<usize, usize> {
        self.marks.binary_search_by_key(&piece, |&(p, _)| p)
    }

    /// The peer said `LOST(piece)`. When the list is over its bound, the lowest entry is
    /// dropped and returned: the caller must stop using the peer up to that piece.
    pub(super) fn note_lost(&mut self, piece: u64) -> Option<u64> {
        match self.find(piece) {
            Ok(at) => {
                if self.marks[at].1 == Mark::Returned {
                    self.marks[at].1 = Mark::Refused;
                }
                None
            }
            Err(at) => {
                self.marks.insert(at, (piece, Mark::Missing));
                (self.marks.len() > MAX_LOST_PIECES).then(|| self.marks.remove(0).0)
            }
        }
    }

    /// The peer said it has `piece`. Returns whether that makes the piece usable again.
    pub(super) fn note_have(&mut self, piece: u64) -> bool {
        match self.find(piece) {
            Ok(at) if self.marks[at].1 == Mark::Missing => {
                self.marks[at].1 = Mark::Returned;
                true
            }
            _ => false,
        }
    }

    pub(super) fn prune_below(&mut self, floor: u64) {
        let passed = self.marks.partition_point(|&(piece, _)| piece < floor);
        self.marks.drain(..passed);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.marks.is_empty()
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.marks.len()
    }
}
