
import hashlib
import hmac
import secrets

SCRYPT_N = 2**14
SCRYPT_R = 8
SCRYPT_P = 1
KEY_LENGTH = 32
SALT_LENGTH = 16
MAX_PASSWORD_BYTES = 1024


def hash_password(password: str) -> str:
    password_bytes = password.encode("utf-8")

    if not password_bytes or len(password_bytes) > MAX_PASSWORD_BYTES:
        raise ValueError("Invalid password length")

    salt = secrets.token_bytes(SALT_LENGTH)

    digest = hashlib.scrypt(
        password_bytes,
        salt=salt,
        n=SCRYPT_N,
        r=SCRYPT_R,
        p=SCRYPT_P,
        dklen=KEY_LENGTH,
    )

    return f"scrypt${salt.hex()}${digest.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        algorithm, salt_hex, digest_hex = stored.split("$")

        if algorithm != "scrypt":
            return False

        salt = bytes.fromhex(salt_hex)
        expected_digest = bytes.fromhex(digest_hex)

        if len(salt) != SALT_LENGTH or len(expected_digest) != KEY_LENGTH:
            return False

        password_bytes = password.encode("utf-8")

        if not password_bytes or len(password_bytes) > MAX_PASSWORD_BYTES:
            return False

        actual_digest = hashlib.scrypt(
            password_bytes,
            salt=salt,
            n=SCRYPT_N,
            r=SCRYPT_R,
            p=SCRYPT_P,
            dklen=KEY_LENGTH,
        )

        return hmac.compare_digest(actual_digest, expected_digest)

    except (ValueError, TypeError):
        return False
