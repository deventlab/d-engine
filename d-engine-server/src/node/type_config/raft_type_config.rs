use d_engine_core::DefaultPurgeExecutor;
use d_engine_core::DefaultStateMachineHandler;
use d_engine_core::DefaultStateMachineWriter;
use d_engine_core::ElectionHandler;
use d_engine_core::LogSizePolicy;
use d_engine_core::RaftLogCore;
use d_engine_core::ReplicationHandler;
use d_engine_core::StateMachine;
use d_engine_core::StorageEngine;
use d_engine_core::Transport;
use d_engine_core::TypeConfig;

use crate::membership::RaftMembership;
use crate::network::grpc::grpc_transport::GrpcTransport;

pub struct RaftTypeConfig<SE, SM, TR = GrpcTransport>
where
    SE: StorageEngine + std::fmt::Debug,
    SM: StateMachine + std::fmt::Debug,
{
    _marker: std::marker::PhantomData<(SE, SM, TR)>,
}

impl<SE, SM, TR> TypeConfig for RaftTypeConfig<SE, SM, TR>
where
    SE: StorageEngine + std::fmt::Debug,
    SM: StateMachine + std::fmt::Debug,
    TR: Transport,
{
    type SE = SE;

    type SM = SM;

    type TR = TR;

    type R = RaftLogCore<Self>;

    type M = RaftMembership<Self>;

    type REP = ReplicationHandler<Self>;

    type E = ElectionHandler<Self>;

    type SMH = DefaultStateMachineHandler<Self>;

    type SMW = DefaultStateMachineWriter<Self>;

    type SNP = LogSizePolicy;

    type PE = DefaultPurgeExecutor<Self>;
}

impl<SE, SM, TR> std::fmt::Debug for RaftTypeConfig<SE, SM, TR>
where
    SE: StorageEngine + std::fmt::Debug,
    SM: StateMachine + std::fmt::Debug,
{
    fn fmt(
        &self,
        f: &mut std::fmt::Formatter<'_>,
    ) -> std::fmt::Result {
        f.debug_struct("RaftTypeConfig").finish()
    }
}
