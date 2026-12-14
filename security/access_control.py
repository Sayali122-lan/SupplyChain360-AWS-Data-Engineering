
"""
SupplyChain360 AWS - Role Based Access Control
"""

from security.security_config import ROLES, DATASET_ACCESS


def check_access(user_id, role, dataset, operation):
    """
    Check whether a user is authorized to perform an operation.

    Returns:
        bool: True if access is authorized.
    """

    role = role.upper()
    dataset = dataset.lower()
    operation = operation.upper()

    if role not in ROLES:
        return False

    if operation not in ROLES[role]["permissions"]:
        return False

    allowed_roles = DATASET_ACCESS.get(dataset, [])

    if role not in allowed_roles:
        return False

    return True


def authorize_access(user_id, role, dataset, operation):
    """
    Enforce access control.
    Raises PermissionError when access is denied.
    """

    if not check_access(user_id, role, dataset, operation):
        raise PermissionError(
            f"Access denied: user={user_id}, "
            f"role={role}, dataset={dataset}, operation={operation}"
        )

    return True


if __name__ == "__main__":

    test_cases = [
        ("user001", "ADMIN", "suppliers", "READ"),
        ("user002", "DATA_ENGINEER", "purchase_orders", "WRITE"),
        ("user003", "DATA_ANALYST", "gold", "READ"),
        ("user004", "BUSINESS_USER", "shipments", "READ"),
        ("user005", "DATA_ANALYST", "suppliers", "READ"),
        ("user006", "DATA_ENGINEER", "inventory", "DELETE")
    ]

    print("=" * 65)
    print("SUPPLYCHAIN360 AWS - ACCESS CONTROL VALIDATION")
    print("=" * 65)

    for user, role, dataset, operation in test_cases:

        result = check_access(user, role, dataset, operation)

        print(
            f"User: {user:<10} "
            f"Role: {role:<15} "
            f"Dataset: {dataset:<18} "
            f"Operation: {operation:<8} "
            f"Result: {'ALLOWED' if result else 'DENIED'}"
        )
