
"""
SupplyChain360 AWS - Sensitive Data Masking
"""

from security.security_config import (
    DATA_CLASSIFICATION,
    MASKING_RULES
)


def mask_value(value, masking_type):
    """Mask a sensitive value."""

    if value is None:
        return None

    value = str(value)

    if not value:
        return value

    if masking_type == "FULL":
        return "*" * len(value)

    if masking_type == "PARTIAL":

        if len(value) <= 2:
            return "*" * len(value)

        return value[0] + ("*" * (len(value) - 2)) + value[-1]

    return value


def mask_record(record):
    """
    Apply field-level masking using configured classifications.

    Returns a new dictionary without modifying the original.
    """

    masked_record = {}

    for field, value in record.items():

        classification = DATA_CLASSIFICATION.get(field)

        masking_type = MASKING_RULES.get(classification)

        if masking_type:
            masked_record[field] = mask_value(value, masking_type)
        else:
            masked_record[field] = value

    return masked_record


if __name__ == "__main__":

    sample_record = {
        "supplier_id": "SUP001",
        "supplier_name": "ABC Supplies",
        "customer_id": "CUST1001",
        "customer_name": "Rahul Sharma",
        "email": "rahul@example.com",
        "phone": "9876543210",
        "bank_account": "123456789012"
    }

    print("=" * 60)
    print("SUPPLYCHAIN360 AWS - DATA MASKING")
    print("=" * 60)

    print("\nOriginal record:")
    print(sample_record)

    print("\nMasked record:")
    print(mask_record(sample_record))
