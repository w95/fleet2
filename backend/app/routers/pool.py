"""Pool status routes (API key auth)."""

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth.dependencies import verify_api_key
from app.db.engine import get_db
from app.db.operations import count_machines_by_pool, get_pool_config
from app.models.api import PoolStatusResponse

router = APIRouter(prefix="/pool", tags=["pool"])


@router.get("/status", response_model=PoolStatusResponse)
async def pool_status(
    api_key: str = Depends(verify_api_key),
    db: AsyncSession = Depends(get_db),
):
    """Get pool status counts."""
    counts = await count_machines_by_pool(db)
    config = await get_pool_config(db)
    return PoolStatusResponse(
        total=sum(counts.values()),
        cold=counts.get("cold", 0),
        starting=counts.get("starting", 0),
        hot=counts.get("hot", 0),
        assigned=counts.get("assigned", 0),
        stopping=counts.get("stopping", 0),
        destroy_queue=counts.get("destroy_queue", 0),
        destroying=counts.get("destroying", 0),
        provisioning=counts.get("provisioning", 0),
        paused=config.paused if config else False,
    )
