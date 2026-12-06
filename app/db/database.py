from sqlalchemy import text
from collections.abc import AsyncGenerator, Callable
from typing_extensions import Annotated
from sqlalchemy.ext.asyncio import (
    create_async_engine,
    async_sessionmaker,
    AsyncSession )
from contextlib import asynccontextmanager, AbstractAsyncContextManager

from ..core.config import get_settings

config = get_settings()
SessionFactory = Callable[[], AbstractAsyncContextManager[AsyncSession]]

def get_database():
    setting = get_settings()
    return setting.DATABASE_URL

DATABASE_URL= get_database()
engine = create_async_engine(DATABASE_URL,echo=False,pool_pre_ping=True,pool_size=10)

SessionLocal = async_sessionmaker(bind=engine,class_=AsyncSession,expire_on_commit=False)


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    async with SessionLocal() as session:
        try:
            yield session
        except:
            await session.rollback()
            raise
        finally:
            await session.close()


@asynccontextmanager
async def get_session() -> AsyncGenerator[AsyncSession, None]:
    async with SessionLocal() as session:
        yield session


def get_session_factory() -> SessionFactory:
    return get_session

async def test_async_connection() -> bool:
    try:
        async with engine.connect() as conn:
            result = await conn.execute(text("SELECT 1"))
            value = result.scalar()
            print(f" database connection test passed (result: {value})")

            return True
    except Exception as e:
        print("--- DEBUG CONFIG ---")
        print(f"Postgres Host: {config.DATABASE_URL}")
        print(f"Redis Host: {config.REDIS_HOST}")
        print(f" database connection test failed: {e}")
        return False