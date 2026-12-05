from __future__ import annotations

from getpass import getpass

from sqlalchemy.orm import Session

from .database import db_session
from .models import User, UserRole
from .security import hash_password


def create_initial_admin(db: Session, username: str, password: str) -> User:
    username = username.strip()
    if not username:
        raise ValueError("Username cannot be empty")
    if len(username) > 100:
        raise ValueError("Username cannot exceed 100 characters")
    if db.query(User.id).first() is not None:
        raise RuntimeError(
            "Cannot bootstrap administrator: the site already has users"
        )

    admin = User(
        username=username,
        password_hash=hash_password(password),
        role=UserRole.admin,
    )
    db.add(admin)
    db.commit()
    return admin


def main() -> None:
    username = input("Administrator username: ").strip()
    password = getpass("Administrator password: ")
    confirmation = getpass("Confirm password: ")
    if password != confirmation:
        raise SystemExit("Passwords do not match")

    with db_session() as db:
        create_initial_admin(db, username, password)

    print(f"Administrator {username!r} created.")


if __name__ == "__main__":
    main()
