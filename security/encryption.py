
"""
SupplyChain360 AWS - Local Data Encryption Demonstration

Uses Fernet authenticated symmetric encryption.
The encryption key is stored locally under secrets/ and must
never be committed to GitHub.

Run from the project root:
    python -m security.encryption generate-key
    python -m security.encryption encrypt <input_file> <encrypted_file>
    python -m security.encryption decrypt <encrypted_file> <output_file>
"""

import argparse
import os
import sys
from pathlib import Path

from cryptography.fernet import Fernet, InvalidToken

PROJECT_ROOT = Path(__file__).resolve().parent.parent
KEY_DIRECTORY = PROJECT_ROOT / "secrets"
KEY_PATH = KEY_DIRECTORY / "supplychain360_fernet.key"


def generate_key():
    """Generate and save a Fernet key if one does not already exist."""
    KEY_DIRECTORY.mkdir(parents=True, exist_ok=True)

    if KEY_PATH.exists():
        raise FileExistsError(
            f"Key already exists at {KEY_PATH}. "
            "It was not overwritten."
        )

    key = Fernet.generate_key()
    KEY_PATH.write_bytes(key)

    print("Encryption key generated successfully.")
    print(f"Local key location: {KEY_PATH}")
    print("IMPORTANT: Keep this key private and outside GitHub.")

    return KEY_PATH


def load_cipher():
    """Load the existing local encryption key."""
    if not KEY_PATH.exists():
        raise FileNotFoundError(
            "Encryption key not found. Run: "
            "python -m security.encryption generate-key"
        )

    key = KEY_PATH.read_bytes().strip()

    try:
        return Fernet(key)
    except Exception as exc:
        raise ValueError("The stored encryption key is invalid.") from exc


def encrypt_file(input_path, output_path):
    """Encrypt a file and write the authenticated token."""
    source = Path(input_path).resolve()
    destination = Path(output_path).resolve()

    if not source.is_file():
        raise FileNotFoundError(f"Input file not found: {source}")

    if source == destination:
        raise ValueError("Input and output paths must be different.")

    if destination.exists():
        raise FileExistsError(
            f"Output already exists: {destination}. "
            "Choose a different output path."
        )

    cipher = load_cipher()
    plaintext = source.read_bytes()
    encrypted = cipher.encrypt(plaintext)

    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes(encrypted)

    print("FILE ENCRYPTION SUCCESSFUL")
    print(f"Input file:  {source}")
    print(f"Output file: {destination}")
    print(f"Original size:  {len(plaintext)} bytes")
    print(f"Encrypted size: {len(encrypted)} bytes")


def decrypt_file(input_path, output_path):
    """Authenticate and decrypt an encrypted file."""
    source = Path(input_path).resolve()
    destination = Path(output_path).resolve()

    if not source.is_file():
        raise FileNotFoundError(f"Encrypted file not found: {source}")

    if source == destination:
        raise ValueError("Input and output paths must be different.")

    if destination.exists():
        raise FileExistsError(
            f"Output already exists: {destination}. "
            "Choose a different output path."
        )

    cipher = load_cipher()
    encrypted = source.read_bytes()

    try:
        plaintext = cipher.decrypt(encrypted)
    except InvalidToken as exc:
        raise ValueError(
            "Decryption failed: invalid token, corrupted file, "
            "or incorrect encryption key."
        ) from exc

    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes(plaintext)

    print("FILE DECRYPTION SUCCESSFUL")
    print(f"Encrypted file: {source}")
    print(f"Decrypted file: {destination}")
    print(f"Recovered size: {len(plaintext)} bytes")


def main():
    parser = argparse.ArgumentParser(
        description="SupplyChain360 AWS local encryption utility"
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser(
        "generate-key",
        help="Generate a new local encryption key"
    )

    encrypt_parser = subparsers.add_parser(
        "encrypt",
        help="Encrypt a file"
    )
    encrypt_parser.add_argument("input_file")
    encrypt_parser.add_argument("output_file")

    decrypt_parser = subparsers.add_parser(
        "decrypt",
        help="Decrypt a file"
    )
    decrypt_parser.add_argument("input_file")
    decrypt_parser.add_argument("output_file")

    args = parser.parse_args()

    try:
        if args.command == "generate-key":
            generate_key()

        elif args.command == "encrypt":
            encrypt_file(args.input_file, args.output_file)

        elif args.command == "decrypt":
            decrypt_file(args.input_file, args.output_file)

    except (FileNotFoundError, FileExistsError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
