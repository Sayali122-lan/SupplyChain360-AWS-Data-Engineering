
"""
SupplyChain360 AWS - Security Configuration
Defines roles, permissions and data classifications.
"""

PROJECT_NAME = "SupplyChain360 AWS"

ROLES = {
    "ADMIN": {
        "description": "Full administrative access",
        "permissions": ["READ", "WRITE", "DELETE", "MANAGE_SECURITY"]
    },
    "DATA_ENGINEER": {
        "description": "Can read and process datasets",
        "permissions": ["READ", "WRITE"]
    },
    "DATA_ANALYST": {
        "description": "Read-only access to approved datasets",
        "permissions": ["READ"]
    },
    "BUSINESS_USER": {
        "description": "Read-only access to curated Gold datasets",
        "permissions": ["READ"]
    }
}

DATASET_ACCESS = {
    "suppliers": ["ADMIN", "DATA_ENGINEER"],
    "products": ["ADMIN", "DATA_ENGINEER"],
    "warehouses": ["ADMIN", "DATA_ENGINEER"],
    "purchase_orders": ["ADMIN", "DATA_ENGINEER"],
    "inventory": ["ADMIN", "DATA_ENGINEER"],
    "shipments": ["ADMIN", "DATA_ENGINEER"],
    "shipment_events": ["ADMIN", "DATA_ENGINEER"],
    "gold": ["ADMIN", "DATA_ENGINEER", "DATA_ANALYST", "BUSINESS_USER"]
}

DATA_CLASSIFICATION = {
    "supplier_id": "INTERNAL",
    "supplier_name": "INTERNAL",
    "customer_id": "CONFIDENTIAL",
    "customer_name": "CONFIDENTIAL",
    "email": "CONFIDENTIAL",
    "phone": "CONFIDENTIAL",
    "address": "CONFIDENTIAL",
    "bank_account": "RESTRICTED",
    "credit_card": "RESTRICTED"
}

MASKING_RULES = {
    "CONFIDENTIAL": "PARTIAL",
    "RESTRICTED": "FULL"
}

AUDIT_LOG_PATH = "monitoring/security_audit/security_audit.jsonl"
