use bytes::Bytes;
use std::{
    cmp::Ordering,
    time::{Duration, Instant},
};
use thiserror::Error;

pub const HEARTBEAT_WIRE_LEN: usize = 49;
const HEARTBEAT_MAGIC: &[u8; 8] = b"RUDIS-HB";
const HEARTBEAT_VERSION: u8 = 1;
pub const REPLICATION_POSITION_WIRE_LEN: usize = 66;
const REPLICATION_POSITION_MAGIC: &[u8; 8] = b"RUDIS-RP";
const REPLICATION_POSITION_VERSION: u8 = 1;

#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
pub struct NodeId([u8; 16]);

impl NodeId {
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    pub fn is_zero(self) -> bool {
        self.0 == [0; 16]
    }

    pub const fn as_bytes(self) -> [u8; 16] {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NodeIdentity {
    pub cluster_id: NodeId,
    pub node_id: NodeId,
    pub incarnation: u64,
}

impl NodeIdentity {
    pub fn validate(self) -> Result<(), ReplicationError> {
        if self.cluster_id.is_zero() || self.node_id.is_zero() {
            return Err(ReplicationError::InvalidIdentity);
        }
        if self.incarnation == 0 {
            return Err(ReplicationError::InvalidIncarnation);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeartbeatMessage {
    identity: NodeIdentity,
}

impl HeartbeatMessage {
    pub fn new(identity: NodeIdentity) -> Result<Self, ReplicationError> {
        identity.validate()?;
        Ok(Self { identity })
    }

    pub const fn identity(self) -> NodeIdentity {
        self.identity
    }

    pub fn encode(self) -> [u8; HEARTBEAT_WIRE_LEN] {
        let identity = self.identity;
        let mut bytes = [0_u8; HEARTBEAT_WIRE_LEN];
        bytes[..HEARTBEAT_MAGIC.len()].copy_from_slice(HEARTBEAT_MAGIC);
        bytes[HEARTBEAT_MAGIC.len()] = HEARTBEAT_VERSION;
        let cluster_start = HEARTBEAT_MAGIC.len() + 1;
        let node_start = cluster_start + 16;
        let incarnation_start = node_start + 16;
        bytes[cluster_start..node_start].copy_from_slice(&identity.cluster_id.as_bytes());
        bytes[node_start..incarnation_start].copy_from_slice(&identity.node_id.as_bytes());
        bytes[incarnation_start..].copy_from_slice(&identity.incarnation.to_be_bytes());
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ReplicationError> {
        if bytes.len() != HEARTBEAT_WIRE_LEN {
            return Err(ReplicationError::InvalidHeartbeatLength {
                expected: HEARTBEAT_WIRE_LEN,
                actual: bytes.len(),
            });
        }
        if &bytes[..HEARTBEAT_MAGIC.len()] != HEARTBEAT_MAGIC {
            return Err(ReplicationError::InvalidHeartbeatMagic);
        }
        if bytes[HEARTBEAT_MAGIC.len()] != HEARTBEAT_VERSION {
            return Err(ReplicationError::UnsupportedHeartbeatVersion {
                version: bytes[HEARTBEAT_MAGIC.len()],
            });
        }
        let cluster_start = HEARTBEAT_MAGIC.len() + 1;
        let node_start = cluster_start + 16;
        let incarnation_start = node_start + 16;
        let mut cluster_id = [0_u8; 16];
        let mut node_id = [0_u8; 16];
        cluster_id.copy_from_slice(&bytes[cluster_start..node_start]);
        node_id.copy_from_slice(&bytes[node_start..incarnation_start]);
        let mut incarnation = [0_u8; 8];
        incarnation.copy_from_slice(&bytes[incarnation_start..]);
        Self::new(NodeIdentity {
            cluster_id: NodeId::from_bytes(cluster_id),
            node_id: NodeId::from_bytes(node_id),
            incarnation: u64::from_be_bytes(incarnation),
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReplicationPositionMessage {
    identity: NodeIdentity,
    position: Option<LogPosition>,
}

impl ReplicationPositionMessage {
    pub fn new(
        identity: NodeIdentity,
        position: Option<LogPosition>,
    ) -> Result<Self, ReplicationError> {
        identity.validate()?;
        if let Some(position) = position {
            validate_log_position(position)?;
        }
        Ok(Self { identity, position })
    }

    pub const fn identity(self) -> NodeIdentity {
        self.identity
    }

    pub const fn position(self) -> Option<LogPosition> {
        self.position
    }

    pub fn encode(self) -> [u8; REPLICATION_POSITION_WIRE_LEN] {
        let mut bytes = [0_u8; REPLICATION_POSITION_WIRE_LEN];
        bytes[..REPLICATION_POSITION_MAGIC.len()].copy_from_slice(REPLICATION_POSITION_MAGIC);
        bytes[REPLICATION_POSITION_MAGIC.len()] = REPLICATION_POSITION_VERSION;
        let cluster_start = REPLICATION_POSITION_MAGIC.len() + 1;
        let node_start = cluster_start + 16;
        let incarnation_start = node_start + 16;
        let presence_offset = incarnation_start + 8;
        let term_offset = presence_offset + 1;
        let index_offset = term_offset + 8;
        bytes[cluster_start..node_start].copy_from_slice(&self.identity.cluster_id.as_bytes());
        bytes[node_start..incarnation_start].copy_from_slice(&self.identity.node_id.as_bytes());
        bytes[incarnation_start..presence_offset]
            .copy_from_slice(&self.identity.incarnation.to_be_bytes());
        if let Some(position) = self.position {
            bytes[presence_offset] = 1;
            bytes[term_offset..index_offset].copy_from_slice(&position.term.to_be_bytes());
            bytes[index_offset..].copy_from_slice(&position.index.to_be_bytes());
        }
        bytes
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ReplicationError> {
        if bytes.len() != REPLICATION_POSITION_WIRE_LEN {
            return Err(ReplicationError::InvalidReplicationPositionLength {
                expected: REPLICATION_POSITION_WIRE_LEN,
                actual: bytes.len(),
            });
        }
        if &bytes[..REPLICATION_POSITION_MAGIC.len()] != REPLICATION_POSITION_MAGIC {
            return Err(ReplicationError::InvalidReplicationPositionMagic);
        }
        if bytes[REPLICATION_POSITION_MAGIC.len()] != REPLICATION_POSITION_VERSION {
            return Err(ReplicationError::UnsupportedReplicationPositionVersion {
                version: bytes[REPLICATION_POSITION_MAGIC.len()],
            });
        }
        let cluster_start = REPLICATION_POSITION_MAGIC.len() + 1;
        let node_start = cluster_start + 16;
        let incarnation_start = node_start + 16;
        let presence_offset = incarnation_start + 8;
        let term_offset = presence_offset + 1;
        let index_offset = term_offset + 8;
        let mut cluster_id = [0_u8; 16];
        let mut node_id = [0_u8; 16];
        cluster_id.copy_from_slice(&bytes[cluster_start..node_start]);
        node_id.copy_from_slice(&bytes[node_start..incarnation_start]);
        let mut incarnation = [0_u8; 8];
        incarnation.copy_from_slice(&bytes[incarnation_start..presence_offset]);
        let position = match bytes[presence_offset] {
            0 => {
                if bytes[term_offset..].iter().any(|byte| *byte != 0) {
                    return Err(ReplicationError::InvalidReplicationPositionPresence);
                }
                None
            }
            1 => {
                let mut term = [0_u8; 8];
                let mut index = [0_u8; 8];
                term.copy_from_slice(&bytes[term_offset..index_offset]);
                index.copy_from_slice(&bytes[index_offset..]);
                Some(LogPosition::new(
                    u64::from_be_bytes(term),
                    u64::from_be_bytes(index),
                ))
            }
            presence => {
                return Err(ReplicationError::InvalidReplicationPositionPresenceValue {
                    value: presence,
                });
            }
        };
        Self::new(
            NodeIdentity {
                cluster_id: NodeId::from_bytes(cluster_id),
                node_id: NodeId::from_bytes(node_id),
                incarnation: u64::from_be_bytes(incarnation),
            },
            position,
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LogPosition {
    pub term: u64,
    pub index: u64,
}

impl LogPosition {
    pub const fn new(term: u64, index: u64) -> Self {
        Self { term, index }
    }
}

fn validate_log_position(position: LogPosition) -> Result<(), ReplicationError> {
    if position.term == 0 || position.index == 0 {
        return Err(ReplicationError::InvalidLogPosition);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LogEntryKind {
    Command,
    Checkpoint,
    RecoveryBarrier,
}

impl LogEntryKind {
    const fn tag(self) -> u8 {
        match self {
            Self::Command => 1,
            Self::Checkpoint => 2,
            Self::RecoveryBarrier => 3,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplicationLogEntry {
    pub position: LogPosition,
    pub leader_id: NodeId,
    pub kind: LogEntryKind,
    pub payload: Bytes,
    pub checksum: u64,
}

impl ReplicationLogEntry {
    pub fn new(
        position: LogPosition,
        leader_id: NodeId,
        kind: LogEntryKind,
        payload: Bytes,
    ) -> Self {
        let checksum = checksum(position, leader_id, kind, &payload);
        Self {
            position,
            leader_id,
            kind,
            payload,
            checksum,
        }
    }

    pub fn verify(&self) -> Result<(), ReplicationError> {
        if self.position.term == 0 || self.position.index == 0 {
            return Err(ReplicationError::InvalidLogPosition);
        }
        let expected = checksum(self.position, self.leader_id, self.kind, &self.payload);
        if self.checksum != expected {
            return Err(ReplicationError::ChecksumMismatch {
                index: self.position.index,
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct ReplicationLog {
    entries: Vec<ReplicationLogEntry>,
    leader_id: Option<NodeId>,
    commit_index: u64,
    applied_index: u64,
}

impl ReplicationLog {
    pub fn for_leader(leader_id: NodeId) -> Self {
        Self {
            entries: Vec::new(),
            leader_id: Some(leader_id),
            commit_index: 0,
            applied_index: 0,
        }
    }

    pub fn append(&mut self, entry: ReplicationLogEntry) -> Result<(), ReplicationError> {
        entry.verify()?;
        if let Some(leader_id) = self.leader_id {
            if entry.leader_id != leader_id {
                return Err(ReplicationError::LeaderMismatch);
            }
        }
        if let Some(existing) = self.entries.last() {
            if entry.position.index <= existing.position.index {
                let offset = usize::try_from(entry.position.index - 1)
                    .map_err(|_| ReplicationError::InvalidLogPosition)?;
                if self.entries.get(offset) == Some(&entry) {
                    return Ok(());
                }
                return Err(ReplicationError::LogDiverged {
                    index: entry.position.index,
                });
            }
            let expected = existing
                .position
                .index
                .checked_add(1)
                .ok_or(ReplicationError::InvalidLogPosition)?;
            if entry.position.index != expected {
                return Err(ReplicationError::LogGap {
                    expected,
                    actual: entry.position.index,
                });
            }
            if entry.position.term < existing.position.term {
                return Err(ReplicationError::TermRegression);
            }
        } else if entry.position.index != 1 {
            return Err(ReplicationError::LogGap {
                expected: 1,
                actual: entry.position.index,
            });
        }
        self.entries.push(entry);
        Ok(())
    }

    pub fn last_position(&self) -> Option<LogPosition> {
        self.entries.last().map(|entry| entry.position)
    }

    pub const fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    pub fn promote(&mut self, leader_id: NodeId, term: u64) -> Result<(), ReplicationError> {
        if leader_id.is_zero() {
            return Err(ReplicationError::InvalidIdentity);
        }
        if term == 0 {
            return Err(ReplicationError::InvalidLogPosition);
        }
        if let Some(last) = self.last_position() {
            if term <= last.term {
                return Err(ReplicationError::TermRegression);
            }
        }
        self.leader_id = Some(leader_id);
        Ok(())
    }

    pub fn suffix_from(&self, from_index: u64) -> Result<&[ReplicationLogEntry], ReplicationError> {
        let last_index = self.last_position().map_or(0, |position| position.index);
        let next_index = last_index
            .checked_add(1)
            .ok_or(ReplicationError::InvalidLogPosition)?;
        if from_index == 0 || from_index > next_index {
            return Err(ReplicationError::LogGap {
                expected: next_index,
                actual: from_index,
            });
        }
        let offset =
            usize::try_from(from_index - 1).map_err(|_| ReplicationError::InvalidLogPosition)?;
        Ok(&self.entries[offset..])
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    pub fn applied_index(&self) -> u64 {
        self.applied_index
    }

    pub fn commit_to(&mut self, index: u64) -> Result<(), ReplicationError> {
        let last = self.last_position().map_or(0, |position| position.index);
        if index > last || index < self.commit_index {
            return Err(ReplicationError::InvalidCommitIndex);
        }
        self.commit_index = index;
        Ok(())
    }

    pub fn apply_to(&mut self, index: u64) -> Result<(), ReplicationError> {
        if index > self.commit_index || index < self.applied_index {
            return Err(ReplicationError::InvalidAppliedIndex);
        }
        self.applied_index = index;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureState {
    Alive,
    Suspect,
    Down,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PeerMember {
    pub identity: NodeIdentity,
    pub state: FailureState,
    pub last_log: Option<LogPosition>,
}

impl PeerMember {
    pub fn new(
        identity: NodeIdentity,
        state: FailureState,
        last_log: Option<LogPosition>,
    ) -> Result<Self, ReplicationError> {
        let member = Self {
            identity,
            state,
            last_log,
        };
        member.validate()?;
        Ok(member)
    }

    pub fn validate(self) -> Result<(), ReplicationError> {
        self.identity.validate()?;
        if let Some(position) = self.last_log {
            if position.term == 0 || position.index == 0 {
                return Err(ReplicationError::InvalidLogPosition);
            }
        }
        Ok(())
    }

    pub fn update(
        &mut self,
        state: FailureState,
        last_log: Option<LogPosition>,
    ) -> Result<(), ReplicationError> {
        let updated = Self::new(self.identity, state, last_log)?;
        *self = updated;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PeerMembershipStats {
    pub alive: usize,
    pub suspect: usize,
    pub down: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailoverDecision {
    Candidate(PeerMember),
    NoCandidate,
}

#[derive(Clone, Debug)]
pub struct PeerMembership {
    max_peers: usize,
    members: Vec<PeerMember>,
}

impl PeerMembership {
    pub fn new(max_peers: usize) -> Result<Self, ReplicationError> {
        if max_peers == 0 {
            return Err(ReplicationError::InvalidMembershipCapacity);
        }
        Ok(Self {
            max_peers,
            members: Vec::new(),
        })
    }

    pub fn len(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    pub fn add(&mut self, member: PeerMember) -> Result<(), ReplicationError> {
        member.validate()?;
        if self
            .members
            .iter()
            .any(|existing| existing.identity.node_id == member.identity.node_id)
        {
            return Err(ReplicationError::PeerAlreadyKnown);
        }
        if self.members.len() >= self.max_peers {
            return Err(ReplicationError::MembershipCapacityExceeded {
                capacity: self.max_peers,
            });
        }
        self.members.push(member);
        Ok(())
    }

    pub fn update(&mut self, member: PeerMember) -> Result<(), ReplicationError> {
        member.validate()?;
        let existing = self
            .members
            .iter_mut()
            .find(|existing| existing.identity.node_id == member.identity.node_id)
            .ok_or(ReplicationError::PeerNotFound)?;
        *existing = member;
        Ok(())
    }

    pub fn update_state(
        &mut self,
        node_id: NodeId,
        state: FailureState,
        last_log: Option<LogPosition>,
    ) -> Result<(), ReplicationError> {
        let member = self
            .members
            .iter_mut()
            .find(|member| member.identity.node_id == node_id)
            .ok_or(ReplicationError::PeerNotFound)?;
        member.update(state, last_log)
    }

    pub fn get(&self, node_id: NodeId) -> Option<PeerMember> {
        self.members
            .iter()
            .find(|member| member.identity.node_id == node_id)
            .copied()
    }

    pub fn remove(&mut self, node_id: NodeId) -> Option<PeerMember> {
        let index = self
            .members
            .iter()
            .position(|member| member.identity.node_id == node_id)?;
        Some(self.members.remove(index))
    }

    pub fn stats(&self) -> PeerMembershipStats {
        let mut stats = PeerMembershipStats::default();
        for member in &self.members {
            match member.state {
                FailureState::Alive => stats.alive += 1,
                FailureState::Suspect => stats.suspect += 1,
                FailureState::Down => stats.down += 1,
            }
        }
        stats
    }

    pub fn select_failover_candidate(&self, current_leader: NodeId) -> FailoverDecision {
        self.members
            .iter()
            .filter(|member| {
                member.state == FailureState::Alive && member.identity.node_id != current_leader
            })
            .min_by(|left, right| compare_failover_candidates(left, right))
            .copied()
            .map_or(FailoverDecision::NoCandidate, FailoverDecision::Candidate)
    }
}

fn compare_failover_candidates(left: &PeerMember, right: &PeerMember) -> Ordering {
    let left_position = left.last_log.unwrap_or(LogPosition::new(0, 0));
    let right_position = right.last_log.unwrap_or(LogPosition::new(0, 0));
    right_position
        .term
        .cmp(&left_position.term)
        .then_with(|| right_position.index.cmp(&left_position.index))
        .then_with(|| {
            left.identity
                .node_id
                .as_bytes()
                .cmp(&right.identity.node_id.as_bytes())
        })
}

#[derive(Clone, Debug)]
pub struct FailureDetector {
    identity: NodeIdentity,
    suspect_after: Duration,
    down_after: Duration,
    last_heartbeat: Option<Instant>,
    state: FailureState,
}

impl FailureDetector {
    pub fn new(
        identity: NodeIdentity,
        suspect_after: Duration,
        down_after: Duration,
    ) -> Result<Self, ReplicationError> {
        identity.validate()?;
        if suspect_after.is_zero() || down_after <= suspect_after {
            return Err(ReplicationError::InvalidFailureTimeouts);
        }
        Ok(Self {
            identity,
            suspect_after,
            down_after,
            last_heartbeat: None,
            state: FailureState::Suspect,
        })
    }

    pub fn observe(
        &mut self,
        heartbeat: NodeIdentity,
        now: Instant,
    ) -> Result<(), ReplicationError> {
        if heartbeat.cluster_id != self.identity.cluster_id
            || heartbeat.node_id != self.identity.node_id
        {
            return Err(ReplicationError::IdentityMismatch);
        }
        if heartbeat.incarnation < self.identity.incarnation {
            return Err(ReplicationError::StaleIncarnation);
        }
        if heartbeat.incarnation > self.identity.incarnation {
            self.identity = heartbeat;
        }
        self.last_heartbeat = Some(now);
        self.state = FailureState::Alive;
        Ok(())
    }

    pub fn state_at(&mut self, now: Instant) -> FailureState {
        if let Some(last) = self.last_heartbeat {
            let elapsed = now.saturating_duration_since(last);
            self.state = if elapsed >= self.down_after {
                FailureState::Down
            } else if elapsed >= self.suspect_after {
                FailureState::Suspect
            } else {
                FailureState::Alive
            };
        }
        self.state
    }

    pub fn state(&self) -> FailureState {
        self.state
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryDecision {
    Noop,
    ApplySuffix { from_index: u64, to_index: u64 },
    Reject(RecoveryRejectReason),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryRejectReason {
    ClusterMismatch,
    LogDiverged,
    GapExceedsRpo,
    SourceBehindLocal,
    PeerUnavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveryProtocol {
    pub max_rpo_entries: u64,
    pub rto_target: Duration,
}

impl RecoveryProtocol {
    pub const fn new(max_rpo_entries: u64, rto_target: Duration) -> Self {
        Self {
            max_rpo_entries,
            rto_target,
        }
    }

    pub fn plan(
        self,
        local: NodeIdentity,
        source: NodeIdentity,
        local_last: Option<LogPosition>,
        source_last: Option<LogPosition>,
    ) -> Result<RecoveryPlan, ReplicationError> {
        RecoveryPlan::build(
            local,
            source,
            local_last,
            source_last,
            self.max_rpo_entries,
            self.rto_target,
        )
    }

    pub fn plan_with_peer_state(
        self,
        local: NodeIdentity,
        source: NodeIdentity,
        local_last: Option<LogPosition>,
        source_last: Option<LogPosition>,
        peer_state: FailureState,
    ) -> Result<RecoveryPlan, ReplicationError> {
        let mut plan = self.plan(local, source, local_last, source_last)?;
        if peer_state == FailureState::Down
            && !matches!(
                plan.decision,
                RecoveryDecision::Reject(RecoveryRejectReason::ClusterMismatch)
                    | RecoveryDecision::Reject(RecoveryRejectReason::LogDiverged)
            )
        {
            plan.decision = RecoveryDecision::Reject(RecoveryRejectReason::PeerUnavailable);
            plan.rpo_entries = 0;
        }
        Ok(plan)
    }

    pub fn plan_with_peer_member(
        self,
        local: NodeIdentity,
        local_last: Option<LogPosition>,
        peer: PeerMember,
    ) -> Result<RecoveryPlan, ReplicationError> {
        self.plan_with_peer_state(local, peer.identity, local_last, peer.last_log, peer.state)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecoveryPlan {
    pub decision: RecoveryDecision,
    pub rpo_entries: u64,
    pub rto_target: Duration,
}

impl RecoveryPlan {
    pub fn build(
        local: NodeIdentity,
        source: NodeIdentity,
        local_last: Option<LogPosition>,
        source_last: Option<LogPosition>,
        max_rpo_entries: u64,
        rto_target: Duration,
    ) -> Result<Self, ReplicationError> {
        local.validate()?;
        source.validate()?;
        if local.cluster_id != source.cluster_id {
            return Ok(Self {
                decision: RecoveryDecision::Reject(RecoveryRejectReason::ClusterMismatch),
                rpo_entries: 0,
                rto_target,
            });
        }
        let local_index = local_last.map_or(0, |position| position.index);
        let source_index = source_last.map_or(0, |position| position.index);
        if let (Some(local_position), Some(source_position)) = (local_last, source_last) {
            let source_reaches_local = source_position.index >= local_position.index;
            let terms_diverge = source_position.term < local_position.term
                || (source_position.index == local_position.index
                    && source_position.term != local_position.term);
            if source_reaches_local && terms_diverge {
                return Ok(Self {
                    decision: RecoveryDecision::Reject(RecoveryRejectReason::LogDiverged),
                    rpo_entries: 0,
                    rto_target,
                });
            }
        }
        if source_index < local_index {
            return Ok(Self {
                decision: RecoveryDecision::Reject(RecoveryRejectReason::SourceBehindLocal),
                rpo_entries: 0,
                rto_target,
            });
        }
        let gap = source_index
            .checked_sub(local_index)
            .ok_or(ReplicationError::InvalidLogPosition)?;
        let decision = if gap == 0 {
            RecoveryDecision::Noop
        } else if gap > max_rpo_entries {
            RecoveryDecision::Reject(RecoveryRejectReason::GapExceedsRpo)
        } else {
            RecoveryDecision::ApplySuffix {
                from_index: local_index
                    .checked_add(1)
                    .ok_or(ReplicationError::InvalidLogPosition)?,
                to_index: source_index,
            }
        };
        Ok(Self {
            decision,
            rpo_entries: gap,
            rto_target,
        })
    }

    pub fn build_with_checksums(
        local: NodeIdentity,
        source: NodeIdentity,
        local_last: Option<(LogPosition, u64)>,
        source_last: Option<(LogPosition, u64)>,
        max_rpo_entries: u64,
        rto_target: Duration,
    ) -> Result<Self, ReplicationError> {
        let local_position = local_last.map(|(position, _)| position);
        let source_position = source_last.map(|(position, _)| position);
        let mut plan = Self::build(
            local,
            source,
            local_position,
            source_position,
            max_rpo_entries,
            rto_target,
        )?;
        if let (Some((local_position, local_checksum)), Some((source_position, source_checksum))) =
            (local_last, source_last)
        {
            if local_position == source_position && local_checksum != source_checksum {
                plan.decision = RecoveryDecision::Reject(RecoveryRejectReason::LogDiverged);
                plan.rpo_entries = 0;
            }
        }
        Ok(plan)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplicationHandoff {
    local: NodeIdentity,
    candidate: NodeIdentity,
    plan: RecoveryPlan,
}

impl ReplicationHandoff {
    pub fn prepare(
        protocol: RecoveryProtocol,
        local: NodeIdentity,
        local_last: Option<LogPosition>,
        candidate: PeerMember,
    ) -> Result<Self, ReplicationError> {
        let plan = protocol.plan_with_peer_member(local, local_last, candidate)?;
        match plan.decision {
            RecoveryDecision::Reject(reason) => {
                return Err(ReplicationError::HandoffRejected { reason });
            }
            RecoveryDecision::Noop | RecoveryDecision::ApplySuffix { .. } => {}
        }
        if candidate.state != FailureState::Alive {
            return Err(ReplicationError::HandoffRejected {
                reason: RecoveryRejectReason::PeerUnavailable,
            });
        }
        Ok(Self {
            local,
            candidate: candidate.identity,
            plan,
        })
    }

    pub const fn candidate(&self) -> NodeIdentity {
        self.candidate
    }

    pub const fn plan(&self) -> RecoveryPlan {
        self.plan
    }

    pub fn complete_takeover(
        &self,
        target: &mut ReplicationLog,
        new_term: u64,
    ) -> Result<LogPosition, ReplicationError> {
        let expected_index = match self.plan.decision {
            RecoveryDecision::Noop => target.last_position().map_or(0, |position| position.index),
            RecoveryDecision::ApplySuffix { to_index, .. } => to_index,
            RecoveryDecision::Reject(reason) => {
                return Err(ReplicationError::HandoffRejected { reason });
            }
        };
        let actual_index = target.last_position().map_or(0, |position| position.index);
        if actual_index != expected_index {
            return Err(ReplicationError::HandoffLogPositionMismatch {
                expected: expected_index,
                actual: actual_index,
            });
        }
        target.promote(self.local.node_id, new_term)?;
        Ok(LogPosition::new(new_term, actual_index))
    }

    pub fn apply_suffix(
        &self,
        target: &mut ReplicationLog,
        entries: &[ReplicationLogEntry],
    ) -> Result<Option<LogPosition>, ReplicationError> {
        match self.plan.decision {
            RecoveryDecision::Noop => {
                if entries.is_empty() {
                    Ok(target.last_position())
                } else {
                    Err(ReplicationError::HandoffUnexpectedEntries)
                }
            }
            RecoveryDecision::ApplySuffix {
                from_index,
                to_index,
            } => {
                let expected_count = to_index
                    .checked_sub(from_index)
                    .and_then(|count| count.checked_add(1))
                    .ok_or(ReplicationError::InvalidLogPosition)?;
                let actual_count = u64::try_from(entries.len())
                    .map_err(|_| ReplicationError::InvalidLogPosition)?;
                if actual_count != expected_count {
                    return Err(ReplicationError::HandoffEntryCount {
                        expected: expected_count,
                        actual: actual_count,
                    });
                }
                let expected_previous = from_index.checked_sub(1).unwrap_or(0);
                let actual_previous = target.last_position().map_or(0, |position| position.index);
                if actual_previous != expected_previous {
                    return Err(ReplicationError::HandoffLogPositionMismatch {
                        expected: expected_previous,
                        actual: actual_previous,
                    });
                }
                let mut staged = target.clone();
                // A target may already have been promoted to its local leader
                // identity. The incoming suffix still belongs to the source
                // candidate, so validate and append it under the candidate
                // leader before the takeover completion promotes the target.
                staged.leader_id = Some(self.candidate.node_id);
                for (offset, entry) in entries.iter().enumerate() {
                    let offset =
                        u64::try_from(offset).map_err(|_| ReplicationError::InvalidLogPosition)?;
                    let expected_index = from_index
                        .checked_add(offset)
                        .ok_or(ReplicationError::InvalidLogPosition)?;
                    if entry.position.index != expected_index {
                        return Err(ReplicationError::LogGap {
                            expected: expected_index,
                            actual: entry.position.index,
                        });
                    }
                    if entry.leader_id != self.candidate.node_id {
                        return Err(ReplicationError::LeaderMismatch);
                    }
                    staged.append(entry.clone())?;
                }
                staged.commit_to(to_index)?;
                staged.apply_to(to_index)?;
                *target = staged;
                Ok(target.last_position())
            }
            RecoveryDecision::Reject(reason) => Err(ReplicationError::HandoffRejected { reason }),
        }
    }
}

#[derive(Debug, Error, Eq, PartialEq)]
pub enum ReplicationError {
    #[error("cluster and node identities must be non-zero")]
    InvalidIdentity,
    #[error("node incarnation must be greater than zero")]
    InvalidIncarnation,
    #[error("log term and index must be greater than zero")]
    InvalidLogPosition,
    #[error("replication log checksum mismatch at index {index}")]
    ChecksumMismatch { index: u64 },
    #[error("replication log has a gap, expected {expected}, got {actual}")]
    LogGap { expected: u64, actual: u64 },
    #[error("replication log diverged at index {index}")]
    LogDiverged { index: u64 },
    #[error("replication log term regressed")]
    TermRegression,
    #[error("replication log leader identity does not match the configured leader")]
    LeaderMismatch,
    #[error("commit index is outside the durable log")]
    InvalidCommitIndex,
    #[error("applied index is outside the committed log")]
    InvalidAppliedIndex,
    #[error("failure detector timeouts are invalid")]
    InvalidFailureTimeouts,
    #[error("heartbeat identity does not match the observed node")]
    IdentityMismatch,
    #[error("heartbeat incarnation is stale")]
    StaleIncarnation,
    #[error("heartbeat frame length must be {expected} bytes, got {actual}")]
    InvalidHeartbeatLength { expected: usize, actual: usize },
    #[error("heartbeat frame magic is invalid")]
    InvalidHeartbeatMagic,
    #[error("heartbeat frame version {version} is unsupported")]
    UnsupportedHeartbeatVersion { version: u8 },
    #[error("peer membership capacity must be greater than zero")]
    InvalidMembershipCapacity,
    #[error("peer is already known")]
    PeerAlreadyKnown,
    #[error("peer is not known")]
    PeerNotFound,
    #[error("peer membership capacity {capacity} exceeded")]
    MembershipCapacityExceeded { capacity: usize },
    #[error("replication handoff rejected: {reason:?}")]
    HandoffRejected { reason: RecoveryRejectReason },
    #[error("replication handoff expected {expected} entries, got {actual}")]
    HandoffEntryCount { expected: u64, actual: u64 },
    #[error("replication handoff expected previous index {expected}, got {actual}")]
    HandoffLogPositionMismatch { expected: u64, actual: u64 },
    #[error("replication handoff received entries for a no-op plan")]
    HandoffUnexpectedEntries,
    #[error("replication position frame length must be {expected} bytes, got {actual}")]
    InvalidReplicationPositionLength { expected: usize, actual: usize },
    #[error("replication position frame magic is invalid")]
    InvalidReplicationPositionMagic,
    #[error("replication position frame version {version} is unsupported")]
    UnsupportedReplicationPositionVersion { version: u8 },
    #[error("replication position frame position presence is invalid")]
    InvalidReplicationPositionPresence,
    #[error("replication position frame presence value {value} is invalid")]
    InvalidReplicationPositionPresenceValue { value: u8 },
}

fn checksum(position: LogPosition, leader_id: NodeId, kind: LogEntryKind, payload: &[u8]) -> u64 {
    let mut hash = 0xcbf29ce484222325_u64;
    for byte in position
        .term
        .to_be_bytes()
        .into_iter()
        .chain(position.index.to_be_bytes())
        .chain(leader_id.0)
        .chain([kind.tag()])
        .chain(payload.iter().copied())
    {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(seed: u8) -> NodeId {
        NodeId::from_bytes([seed; 16])
    }

    fn identity(seed: u8) -> NodeIdentity {
        NodeIdentity {
            cluster_id: node(1),
            node_id: node(seed),
            incarnation: 1,
        }
    }

    #[test]
    fn identity_rejects_zero_values() {
        assert_eq!(
            NodeIdentity {
                cluster_id: NodeId::default(),
                node_id: node(2),
                incarnation: 1,
            }
            .validate(),
            Err(ReplicationError::InvalidIdentity)
        );
    }

    #[test]
    fn log_enforces_contiguous_positions_and_idempotent_duplicates() {
        let leader = node(2);
        let mut log = ReplicationLog::default();
        let first = ReplicationLogEntry::new(
            LogPosition::new(1, 1),
            leader,
            LogEntryKind::Command,
            Bytes::from_static(b"SET a 1"),
        );
        log.append(first.clone()).unwrap();
        log.append(first).unwrap();
        let gap = ReplicationLogEntry::new(
            LogPosition::new(1, 3),
            leader,
            LogEntryKind::Command,
            Bytes::from_static(b"SET c 3"),
        );
        assert_eq!(
            log.append(gap),
            Err(ReplicationError::LogGap {
                expected: 2,
                actual: 3
            })
        );
    }

    #[test]
    fn failure_detector_transitions_with_explicit_time() {
        let start = Instant::now();
        let mut detector =
            FailureDetector::new(identity(2), Duration::from_secs(5), Duration::from_secs(10))
                .unwrap();
        detector.observe(identity(2), start).unwrap();
        assert_eq!(
            detector.state_at(start + Duration::from_secs(6)),
            FailureState::Suspect
        );
        assert_eq!(
            detector.state_at(start + Duration::from_secs(11)),
            FailureState::Down
        );
        detector
            .observe(identity(2), start + Duration::from_secs(12))
            .unwrap();
        assert_eq!(detector.state(), FailureState::Alive);
    }

    #[test]
    fn recovery_plan_bounds_rpo() {
        let local = identity(2);
        let source = identity(3);
        let plan = RecoveryPlan::build(
            local,
            source,
            Some(LogPosition::new(2, 4)),
            Some(LogPosition::new(2, 8)),
            8,
            Duration::from_secs(30),
        )
        .unwrap();
        assert_eq!(plan.rpo_entries, 4);
        assert_eq!(
            plan.decision,
            RecoveryDecision::ApplySuffix {
                from_index: 5,
                to_index: 8
            }
        );
    }

    #[test]
    fn replication_position_wire_round_trips_and_rejects_corruption() {
        let message =
            ReplicationPositionMessage::new(identity(3), Some(LogPosition::new(4, 9))).unwrap();
        let encoded = message.encode();
        assert_eq!(encoded.len(), REPLICATION_POSITION_WIRE_LEN);
        assert_eq!(ReplicationPositionMessage::decode(&encoded), Ok(message));

        let empty = ReplicationPositionMessage::new(identity(3), None).unwrap();
        let empty_encoded = empty.encode();
        assert_eq!(
            ReplicationPositionMessage::decode(&empty_encoded),
            Ok(empty)
        );

        assert_eq!(
            ReplicationPositionMessage::decode(&encoded[..encoded.len() - 1]),
            Err(ReplicationError::InvalidReplicationPositionLength {
                expected: REPLICATION_POSITION_WIRE_LEN,
                actual: REPLICATION_POSITION_WIRE_LEN - 1,
            })
        );
        let mut bad_magic = encoded;
        bad_magic[0] ^= 1;
        assert_eq!(
            ReplicationPositionMessage::decode(&bad_magic),
            Err(ReplicationError::InvalidReplicationPositionMagic)
        );
        let mut bad_presence = encoded;
        bad_presence[49] = 2;
        assert_eq!(
            ReplicationPositionMessage::decode(&bad_presence),
            Err(ReplicationError::InvalidReplicationPositionPresenceValue { value: 2 })
        );
    }

    #[test]
    fn replication_handoff_applies_verified_suffix() {
        let local = identity(2);
        let candidate = PeerMember::new(
            identity(3),
            FailureState::Alive,
            Some(LogPosition::new(2, 8)),
        )
        .unwrap();
        let mut target = ReplicationLog::for_leader(candidate.identity.node_id);
        for index in 1..=4 {
            target
                .append(ReplicationLogEntry::new(
                    LogPosition::new(2, index),
                    candidate.identity.node_id,
                    LogEntryKind::Command,
                    Bytes::from(format!("SET k{index} {index}")),
                ))
                .unwrap();
        }
        let handoff = ReplicationHandoff::prepare(
            RecoveryProtocol::new(8, Duration::from_secs(30)),
            local,
            target.last_position(),
            candidate,
        )
        .unwrap();
        assert_eq!(
            handoff.plan().decision,
            RecoveryDecision::ApplySuffix {
                from_index: 5,
                to_index: 8,
            }
        );
        let entries = (5..=8)
            .map(|index| {
                ReplicationLogEntry::new(
                    LogPosition::new(2, index),
                    candidate.identity.node_id,
                    LogEntryKind::Command,
                    Bytes::from(format!("SET k{index} {index}")),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            handoff.apply_suffix(&mut target, &entries),
            Ok(Some(LogPosition::new(2, 8)))
        );
        assert_eq!(target.commit_index(), 8);
        assert_eq!(target.applied_index(), 8);
        assert_eq!(target.suffix_from(5).unwrap().len(), 4);
        assert_eq!(
            handoff.complete_takeover(&mut target, 3),
            Ok(LogPosition::new(3, 8))
        );
        assert_eq!(target.leader_id(), Some(local.node_id));
        target
            .append(ReplicationLogEntry::new(
                LogPosition::new(3, 9),
                local.node_id,
                LogEntryKind::Command,
                Bytes::from_static(b"SET promoted 1"),
            ))
            .unwrap();
        assert_eq!(target.last_position(), Some(LogPosition::new(3, 9)));

        let next_candidate = PeerMember::new(
            candidate.identity,
            FailureState::Alive,
            Some(LogPosition::new(4, 12)),
        )
        .unwrap();
        let next_handoff = ReplicationHandoff::prepare(
            RecoveryProtocol::new(8, Duration::from_secs(30)),
            local,
            target.last_position(),
            next_candidate,
        )
        .unwrap();
        let next_entries = (10..=12)
            .map(|index| {
                ReplicationLogEntry::new(
                    LogPosition::new(4, index),
                    candidate.identity.node_id,
                    LogEntryKind::Command,
                    Bytes::from(format!("SET next{index} {index}")),
                )
            })
            .collect::<Vec<_>>();
        next_handoff
            .apply_suffix(&mut target, &next_entries)
            .unwrap();
        assert_eq!(
            next_handoff.complete_takeover(&mut target, 5),
            Ok(LogPosition::new(5, 12))
        );
        assert_eq!(target.leader_id(), Some(local.node_id));
    }

    #[test]
    fn replication_handoff_rejects_unavailable_integrity_and_replay() {
        let local = identity(2);
        let protocol = RecoveryProtocol::new(8, Duration::from_secs(30));
        let down = PeerMember::new(
            identity(3),
            FailureState::Down,
            Some(LogPosition::new(2, 8)),
        )
        .unwrap();
        assert_eq!(
            ReplicationHandoff::prepare(protocol, local, Some(LogPosition::new(2, 4)), down),
            Err(ReplicationError::HandoffRejected {
                reason: RecoveryRejectReason::PeerUnavailable,
            })
        );

        let mismatch = PeerMember::new(
            NodeIdentity {
                cluster_id: node(9),
                node_id: node(3),
                incarnation: 1,
            },
            FailureState::Alive,
            Some(LogPosition::new(2, 8)),
        )
        .unwrap();
        assert_eq!(
            ReplicationHandoff::prepare(protocol, local, Some(LogPosition::new(2, 4)), mismatch),
            Err(ReplicationError::HandoffRejected {
                reason: RecoveryRejectReason::ClusterMismatch,
            })
        );

        let diverged = PeerMember::new(
            identity(3),
            FailureState::Alive,
            Some(LogPosition::new(1, 8)),
        )
        .unwrap();
        assert_eq!(
            ReplicationHandoff::prepare(protocol, local, Some(LogPosition::new(2, 4)), diverged),
            Err(ReplicationError::HandoffRejected {
                reason: RecoveryRejectReason::LogDiverged,
            })
        );

        let candidate = PeerMember::new(
            identity(3),
            FailureState::Alive,
            Some(LogPosition::new(2, 5)),
        )
        .unwrap();
        let mut target = ReplicationLog::for_leader(candidate.identity.node_id);
        target
            .append(ReplicationLogEntry::new(
                LogPosition::new(2, 1),
                candidate.identity.node_id,
                LogEntryKind::Command,
                Bytes::from_static(b"SET a 1"),
            ))
            .unwrap();
        let handoff =
            ReplicationHandoff::prepare(protocol, local, target.last_position(), candidate)
                .unwrap();
        let mut bad = ReplicationLogEntry::new(
            LogPosition::new(2, 2),
            candidate.identity.node_id,
            LogEntryKind::Command,
            Bytes::from_static(b"SET b 2"),
        );
        bad.checksum ^= 1;
        assert_eq!(
            handoff.apply_suffix(&mut target, &[bad]),
            Err(ReplicationError::ChecksumMismatch { index: 2 })
        );
        assert_eq!(target.last_position(), Some(LogPosition::new(2, 1)));
    }

    #[test]
    fn peer_membership_rejects_duplicates_and_tracks_state_counts() {
        let mut membership = PeerMembership::new(2).unwrap();
        let peer = PeerMember::new(
            identity(3),
            FailureState::Alive,
            Some(LogPosition::new(2, 4)),
        )
        .unwrap();
        membership.add(peer).unwrap();
        assert_eq!(
            membership.add(peer),
            Err(ReplicationError::PeerAlreadyKnown)
        );
        membership
            .update_state(node(3), FailureState::Suspect, Some(LogPosition::new(2, 5)))
            .unwrap();
        assert_eq!(
            membership.stats(),
            PeerMembershipStats {
                alive: 0,
                suspect: 1,
                down: 0,
            }
        );
        assert_eq!(
            membership.get(node(3)).unwrap().last_log,
            Some(LogPosition::new(2, 5))
        );
        assert_eq!(membership.remove(node(3)).unwrap().identity, identity(3));
        assert!(membership.is_empty());
    }

    #[test]
    fn peer_membership_selects_only_alive_highest_log_deterministically() {
        let mut membership = PeerMembership::new(5).unwrap();
        membership
            .add(
                PeerMember::new(
                    identity(2),
                    FailureState::Alive,
                    Some(LogPosition::new(5, 9)),
                )
                .unwrap(),
            )
            .unwrap();
        membership
            .add(
                PeerMember::new(
                    identity(3),
                    FailureState::Alive,
                    Some(LogPosition::new(4, 10)),
                )
                .unwrap(),
            )
            .unwrap();
        membership
            .add(
                PeerMember::new(
                    identity(4),
                    FailureState::Alive,
                    Some(LogPosition::new(4, 10)),
                )
                .unwrap(),
            )
            .unwrap();
        membership
            .add(
                PeerMember::new(
                    identity(5),
                    FailureState::Down,
                    Some(LogPosition::new(9, 99)),
                )
                .unwrap(),
            )
            .unwrap();
        assert!(matches!(
            membership.select_failover_candidate(node(2)),
            FailoverDecision::Candidate(member) if member.identity.node_id == node(3)
        ));
        membership
            .update_state(node(3), FailureState::Down, Some(LogPosition::new(4, 10)))
            .unwrap();
        membership
            .update_state(
                node(4),
                FailureState::Suspect,
                Some(LogPosition::new(4, 10)),
            )
            .unwrap();
        assert_eq!(
            membership.select_failover_candidate(node(2)),
            FailoverDecision::NoCandidate
        );
    }

    #[test]
    fn peer_membership_enforces_capacity_and_recovery_priorities() {
        assert!(matches!(
            PeerMembership::new(0),
            Err(ReplicationError::InvalidMembershipCapacity)
        ));
        let local = identity(2);
        let protocol = RecoveryProtocol::new(8, Duration::from_secs(30));
        let mismatched = PeerMember::new(
            NodeIdentity {
                cluster_id: node(9),
                node_id: node(3),
                incarnation: 1,
            },
            FailureState::Down,
            Some(LogPosition::new(2, 8)),
        )
        .unwrap();
        let mismatch_plan = protocol
            .plan_with_peer_member(local, Some(LogPosition::new(2, 4)), mismatched)
            .unwrap();
        assert_eq!(
            mismatch_plan.decision,
            RecoveryDecision::Reject(RecoveryRejectReason::ClusterMismatch)
        );

        let diverged = PeerMember::new(
            identity(3),
            FailureState::Down,
            Some(LogPosition::new(3, 4)),
        )
        .unwrap();
        let divergence_plan = protocol
            .plan_with_peer_member(local, Some(LogPosition::new(2, 4)), diverged)
            .unwrap();
        assert_eq!(
            divergence_plan.decision,
            RecoveryDecision::Reject(RecoveryRejectReason::LogDiverged)
        );

        let unavailable = PeerMember::new(
            identity(3),
            FailureState::Down,
            Some(LogPosition::new(2, 8)),
        )
        .unwrap();
        let unavailable_plan = protocol
            .plan_with_peer_member(local, Some(LogPosition::new(2, 4)), unavailable)
            .unwrap();
        assert_eq!(
            unavailable_plan.decision,
            RecoveryDecision::Reject(RecoveryRejectReason::PeerUnavailable)
        );
    }
}
