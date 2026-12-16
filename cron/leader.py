"""
Compatibility wrapper for cron.leader.
Re-exports DistributedScheduler, LeaderElectionCoordinator, and NodeRole.
"""

from cron.election import LeaderElectionCoordinator, LeaseRecord, NodeRole
from cron.scheduler import DistributedScheduler, ExecutionStatus, JobExecutionLog

__all__ = [
    "DistributedScheduler",
    "ExecutionStatus",
    "JobExecutionLog",
    "LeaderElectionCoordinator",
    "LeaseRecord",
    "NodeRole",
]
