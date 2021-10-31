"""Script for encrypting and decrypting messages."""

import os
from cryptography.fernet import Fernet

# Throw it in .ssh to make setup easier.  Strict permission should be set on this path.
KEY_PATH = os.path.expanduser("~/.ssh/")


def generate_key(key_filename):
    key = Fernet.generate_key()
    make_dirs(KEY_PATH)
    with open(KEY_PATH + key_filename, "wb+") as fp:
        fp.write(key)
    return key


def encrypt_message():
    file_name = input("Enter key name (will be stored file ~/.keys/[key name]): ")
    message = input("Enter message to encrypt: ")
    key = generate_key(file_name)
    encoded_message = message.encode()
    fern = Fernet(key)
    print("Encryped message: ", fern.encrypt(encoded_message))


def decrypt_message(key_name, encrypted_message):
    """
    Decrypts an encrypted message
    """
    with open(KEY_PATH + key_name, "r") as fp:
        key = fp.read()
    fern = Fernet(key)
    decrypted_message = fern.decrypt(encrypted_message)
    return decrypted_message.decode()


def make_dirs(path):
  try:
    os.makedirs(path)
  except OSError:
    if not os.path.isdir(path):
      raise


if __name__ == "__main__":
    encrypt_message()
