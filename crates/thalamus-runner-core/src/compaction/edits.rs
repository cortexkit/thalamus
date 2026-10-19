//! Immutable plan snapshots share their prefix. Appending a step's tags must not
//! copy the entire history when a caller still holds the previous boundary.
use super::plan::Edit;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{fmt, sync::Arc};

#[derive(Clone, Default)]
pub struct Edits {
    base: Arc<Vec<Arc<Edit>>>,
    tail: Option<Arc<Chunk>>,
    len: usize,
}
struct Chunk {
    previous: Option<Arc<Chunk>>,
    edits: Vec<Arc<Edit>>,
}
impl Drop for Chunk {
    fn drop(&mut self) {
        // A long session can have hundreds of thousands of step chunks. Release
        // unshared ancestors iteratively rather than recursing down that chain.
        let mut previous = self.previous.take();
        while let Some(node) = previous {
            match Arc::try_unwrap(node) {
                Ok(mut node) => previous = node.previous.take(),
                Err(_) => break,
            }
        }
    }
}
impl Edits {
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn iter(&self) -> impl Iterator<Item = &Edit> {
        let mut chunks = Vec::new();
        let mut tail = self.tail.as_deref();
        while let Some(chunk) = tail {
            chunks.push(chunk.edits.as_slice());
            tail = chunk.previous.as_deref();
        }
        chunks.push(self.base.as_slice());
        chunks.into_iter().rev().flatten().map(Arc::as_ref)
    }
    pub fn push(&mut self, edit: Edit) {
        if self.tail.is_none() {
            Arc::make_mut(&mut self.base).push(Arc::new(edit));
            self.len += 1;
        } else {
            self.append(vec![edit]);
        }
    }
    pub fn append(&mut self, edits: Vec<Edit>) {
        if edits.is_empty() {
            return;
        }
        self.append_shared(edits.into_iter().map(Arc::new).collect());
    }
    pub fn append_shared(&mut self, edits: Vec<Arc<Edit>>) {
        if edits.is_empty() {
            return;
        }
        self.len += edits.len();
        self.tail = Some(Arc::new(Chunk {
            previous: self.tail.take(),
            edits,
        }));
    }
    pub fn contains(&self, edit: &Edit) -> bool {
        self.iter().any(|e| e == edit)
    }
    pub fn retain(&mut self, mut keep: impl FnMut(&Edit) -> bool) {
        *self = self
            .iter()
            .filter(|edit| keep(edit))
            .cloned()
            .collect::<Vec<_>>()
            .into();
    }
}
impl From<Vec<Edit>> for Edits {
    fn from(edits: Vec<Edit>) -> Self {
        Self {
            len: edits.len(),
            base: Arc::new(edits.into_iter().map(Arc::new).collect()),
            tail: None,
        }
    }
}
impl PartialEq for Edits {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.iter().eq(other.iter())
    }
}
impl Eq for Edits {}
impl PartialEq<Vec<Edit>> for Edits {
    fn eq(&self, other: &Vec<Edit>) -> bool {
        self.iter().eq(other.iter())
    }
}
impl fmt::Debug for Edits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}
impl IntoIterator for Edits {
    type Item = Edit;
    type IntoIter = std::vec::IntoIter<Edit>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter().cloned().collect::<Vec<_>>().into_iter()
    }
}
impl<'a> IntoIterator for &'a Edits {
    type Item = &'a Edit;
    type IntoIter = Box<dyn Iterator<Item = &'a Edit> + 'a>;
    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.iter())
    }
}
impl Serialize for Edits {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.iter())
    }
}
impl<'de> Deserialize<'de> for Edits {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Vec::<Edit>::deserialize(deserializer).map(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn snapshots_share_history_without_mutating_older_boundaries() {
        let edit = |n| Edit::RemovePart {
            mid: format!("m{n}"),
            part: "p".into(),
        };
        let mut edits: Edits = vec![edit(0)].into();
        let old = edits.clone();
        for n in 1..175_000 {
            edits.append(vec![edit(n)]);
        }
        assert_eq!(old, vec![edit(0)]);
        assert_eq!(edits.len(), 175_000);
        assert_eq!(edits.iter().next(), Some(&edit(0)));
        drop(edits);
    }
}
