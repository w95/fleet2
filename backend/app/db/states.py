"""Machine states (the values of ``machines.pool``) and the groups the
transition rules use.

Every change of state goes through ``app.db.operations.transition_machine``
or one of the functions beside it; see the module docstring there.
"""

# Not yet set up: the replenisher has created the Fly machine and registered
# its row, and is stopping it and setting its DOMAIN. Never claimed; it becomes
# cold once Fly reports it stopped.
PROVISIONING = "provisioning"
# Confirmed stopped by Fly: the only state a cold start claims from.
COLD = "cold"
STARTING = "starting"
HOT = "hot"
ASSIGNED = "assigned"
STOPPING = "stopping"
DESTROY_QUEUE = "destroy_queue"
DESTROYING = "destroying"
DESTROYED = "destroyed"

ALL = frozenset(
    {
        PROVISIONING,
        COLD,
        STARTING,
        HOT,
        ASSIGNED,
        STOPPING,
        DESTROY_QUEUE,
        DESTROYING,
        DESTROYED,
    }
)

# Entering one of these starts the running-time clock (hot_since) unless it
# is already running.
RUNNING = frozenset({HOT, ASSIGNED})

# Entering one of these closes the running-time clock: the machine is stopped
# or gone. Time spent in stopping, destroy_queue and destroying still counts,
# because the machine can still be running then.
CLOCK_CLOSING = frozenset({COLD, DESTROYED})

# Every state a machine can still leave.
NOT_DESTROYED = ALL - {DESTROYED}

# A Fly call may be in progress: the row was moved here before the call and
# moves on when its outcome is committed. If the caller dies or the call
# fails, the row stays here until the dead watcher reconciles it.
IN_FLIGHT = frozenset({PROVISIONING, STARTING, STOPPING, DESTROYING})

# Already on the way to destroyed.
DESTROY_PATH = frozenset({DESTROY_QUEUE, DESTROYING})
