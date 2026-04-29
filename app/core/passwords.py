import base64
import hashlib
import hmac
import secrets


_PBKDF2_ROUNDS = 600_000
_ALGORITHM = "pbkdf2_sha256"


def hash_password(password: str) -> str:
    # 使用 PBKDF2 做密码哈希，避免在数据库中保存明文密码。
    salt = secrets.token_bytes(16)
    derived_key = hashlib.pbkdf2_hmac(
        "sha256",
        password.encode("utf-8"),
        salt,
        _PBKDF2_ROUNDS,
    )
    return "$".join(
        [
            _ALGORITHM,
            str(_PBKDF2_ROUNDS),
            base64.b64encode(salt).decode("ascii"),
            base64.b64encode(derived_key).decode("ascii"),
        ]
    )


def verify_password(password: str, password_hash: str) -> bool:
    try:
        algorithm, rounds, encoded_salt, encoded_hash = password_hash.split("$", 3)
    except ValueError:
        return False

    if algorithm != _ALGORITHM:
        return False

    salt = base64.b64decode(encoded_salt.encode("ascii"))
    expected_hash = base64.b64decode(encoded_hash.encode("ascii"))
    actual_hash = hashlib.pbkdf2_hmac(
        "sha256",
        password.encode("utf-8"),
        salt,
        int(rounds),
    )
    return hmac.compare_digest(actual_hash, expected_hash)
