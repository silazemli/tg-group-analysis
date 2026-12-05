import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from tg_group_analysis.bootstrap_admin import create_initial_admin
from tg_group_analysis.models import Base, User, UserRole
from tg_group_analysis.security import verify_password


@pytest.fixture
def db_session():
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine) as db:
        yield db
    engine.dispose()


def test_bootstrap_creates_first_admin_with_hashed_password(db_session) -> None:
    admin = create_initial_admin(db_session, "  owner  ", "secure-test-password")

    assert admin.username == "owner"
    assert admin.role == UserRole.admin
    assert admin.password_hash != "secure-test-password"
    assert verify_password("secure-test-password", admin.password_hash)


def test_bootstrap_refuses_database_with_existing_user(db_session) -> None:
    db_session.add(
        User(username="existing", password_hash="unused", role=UserRole.user)
    )
    db_session.commit()

    with pytest.raises(RuntimeError, match="already has users"):
        create_initial_admin(db_session, "owner", "secure-test-password")


def test_bootstrap_refuses_empty_username(db_session) -> None:
    with pytest.raises(ValueError, match="Username cannot be empty"):
        create_initial_admin(db_session, "  ", "secure-test-password")
