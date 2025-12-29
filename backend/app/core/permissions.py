def require_permission(permission_name: str, org_id_param: str = "org_id"):
    def _dep():
        return None
    return _dep
