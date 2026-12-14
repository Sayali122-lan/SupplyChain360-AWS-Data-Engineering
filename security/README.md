
# SupplyChain360 AWS – Security and Governance

## 1. Objective

Implement and demonstrate local security controls for the SupplyChain360 AWS data engineering platform.

The module covers role-based access control, dataset permissions, sensitive data masking, security audit logging and file encryption.

## 2. Security Components

### 2.1 Role-Based Access Control (RBAC)

| Role | Permissions |
|---|---|
| ADMIN | READ, WRITE, DELETE, MANAGE_SECURITY |
| DATA_ENGINEER | READ, WRITE |
| DATA_ANALYST | READ |
| BUSINESS_USER | READ |

### 2.2 Dataset-Level Access Control

Access permissions are configured for the following datasets:

- Suppliers
- Products
- Warehouses
- Purchase Orders
- Inventory
- Shipments
- Shipment Events
- Gold datasets

Unauthorized operations are denied by the access-control module.

### 2.3 Data Classification and Masking

| Classification | Masking |
|---|---|
| INTERNAL | No masking by default |
| CONFIDENTIAL | Partial masking |
| RESTRICTED | Full masking |

Sensitive fields include customer names, email addresses, phone numbers and bank account information.

### 2.4 Security Audit Logging

Security events are recorded in JSON Lines format.

Audit information includes:
- UTC timestamp
- User ID
- Role
- Dataset
- Operation
- Access status
- Reason for denial, when applicable

Audit output:

`monitoring/security_audit/security_audit.jsonl`

### 2.5 File Encryption

Local file encryption uses Fernet authenticated symmetric encryption from the Python Cryptography library.

Capabilities:
- Generate a local encryption key.
- Encrypt files.
- Decrypt encrypted files.
- Detect corrupted data or incorrect keys.
- Verify recovered files using SHA256 hashes.

The encryption key is stored locally at:

`secrets/supplychain360_fernet.key`

The key must never be committed to GitHub.

## 3. Project Structure

```text
security/
    __init__.py
    security_config.py
    access_control.py
    data_masking.py
    security_audit.py
    encryption.py
    README.md

tests/
    test_security_encryption.py

monitoring/
    security_audit/
        security_audit.jsonl

secrets/
    supplychain360_fernet.key
```

## 4. Dependencies

Install the encryption dependency:

```powershell
python -m pip install cryptography
```

## 5. Execution Instructions

Run commands from the project root.

### Access control

```powershell
python -m security.access_control
```

### Data masking

```powershell
python -m security.data_masking
```

### Security audit

```powershell
python -m security.security_audit
```

### Generate encryption key

```powershell
python -m security.encryption generate-key
```

### Encrypt a file

```powershell
python -m security.encryption encrypt input.txt encrypted.enc
```

### Decrypt a file

```powershell
python -m security.encryption decrypt encrypted.enc decrypted.txt
```

### Run encryption tests

```powershell
python -m unittest tests.test_security_encryption -v
```

## 6. Validation Evidence

The local implementation has been tested for:

- Allowed and denied access decisions.
- Sensitive data masking.
- Security audit event generation.
- Encryption and decryption.
- Encrypted content differing from plaintext.
- Rejection of tampered encrypted data.
- Rejection of an incorrect encryption key.
- SHA256 equality between original and decrypted test files.

Encryption automated tests: 4 passed.

## 7. Security Limitations

This implementation is a local security engineering demonstration.

It does not provide:
- Production identity management.
- AWS IAM integration.
- AWS KMS key management.
- Centralized secrets management.
- Enterprise key rotation.
- Cloud-native encryption policies.

These require separate cloud integration and deployment.

## 8. Security Best Practices

- Never commit encryption keys or credentials.
- Keep secrets outside source control.
- Restrict access to audit logs.
- Use separate keys for different environments.
- Back up encryption keys securely.
- Do not store production sensitive data in test files.
