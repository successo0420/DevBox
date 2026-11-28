from fastapi import APIRouter

from src.api.demo.audit import router as audit_router
from src.api.demo.catalog import router as catalog_router
from src.api.demo.deployments import router as deployments_router
from src.api.demo.events import router as events_router

router = APIRouter(prefix="/api/v1")
router.include_router(catalog_router)
router.include_router(events_router)
router.include_router(audit_router)
router.include_router(deployments_router)
