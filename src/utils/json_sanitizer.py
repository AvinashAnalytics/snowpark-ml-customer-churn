"""
JSON Sanitization Utility for Snowpark Churn Project

Provides functions to sanitize Python objects before JSON serialization,
handling NaN/Inf values that would otherwise produce invalid JSON.

Author: Snowpark Churn Project Team
Date: 2025-11-18
"""

try:
    import numpy as np
    NUMPY_AVAILABLE = True
except ImportError:
    NUMPY_AVAILABLE = False
    np = None

from typing import Any, Dict, List, Union


def sanitize_dict_for_json(obj: Any) -> Any:
    """
    Recursively sanitize object for JSON serialization.
    
    Converts:
    - NaN → None (SQL NULL)
    - Inf/-Inf → None (SQL NULL)
    - numpy types → native Python types
    
    Args:
        obj: Object to sanitize (dict, list, scalar)
    
    Returns:
        Sanitized object safe for JSON serialization
    
    Examples:
        >>> import numpy as np
        >>> data = {"score": np.nan, "count": np.int64(42)}
        >>> sanitize_dict_for_json(data)
        {'score': None, 'count': 42}
        
        >>> metrics = {"f1": 0.85, "auc": float('inf')}
        >>> sanitize_dict_for_json(metrics)
        {'f1': 0.85, 'auc': None}
    """
    if isinstance(obj, dict):
        return {k: sanitize_dict_for_json(v) for k, v in obj.items()}
    
    elif isinstance(obj, (list, tuple)):
        return [sanitize_dict_for_json(item) for item in obj]
    
    elif isinstance(obj, (float,)):
        # Convert NaN/Inf to None (pure Python floats)
        if obj != obj or obj == float('inf') or obj == float('-inf'):  # NaN check and Inf check
            return None
        return float(obj)
    
    elif NUMPY_AVAILABLE and isinstance(obj, (np.floating,)):
        # Convert NaN/Inf to None (numpy floats)
        if np.isnan(obj) or np.isinf(obj):
            return None
        return float(obj)
    
    elif NUMPY_AVAILABLE and isinstance(obj, (np.integer, np.int64, np.int32)):
        return int(obj)
    
    elif NUMPY_AVAILABLE and isinstance(obj, np.ndarray):
        return sanitize_dict_for_json(obj.tolist())
    
    elif NUMPY_AVAILABLE and isinstance(obj, np.bool_):
        return bool(obj)
    
    else:
        return obj


def validate_json_safe(obj: Any) -> List[str]:
    """
    Validate object for JSON safety and return list of issues.
    
    Args:
        obj: Object to validate
    
    Returns:
        List of issue descriptions (empty if valid)
    
    Examples:
        >>> import numpy as np
        >>> issues = validate_json_safe({"score": np.nan})
        >>> print(issues)
        ['Found NaN at path: score']
    """
    issues = []
    
    def check_recursive(value, path="root"):
        if isinstance(value, dict):
            for k, v in value.items():
                check_recursive(v, f"{path}.{k}")
        elif isinstance(value, (list, tuple)):
            for i, item in enumerate(value):
                check_recursive(item, f"{path}[{i}]")
        elif isinstance(value, float):
            # Pure Python float checks
            if value != value:  # NaN check
                issues.append(f"Found NaN at path: {path}")
            elif value == float('inf') or value == float('-inf'):
                issues.append(f"Found Inf at path: {path}")
        elif NUMPY_AVAILABLE and isinstance(value, (np.floating,)):
            if np.isnan(value):
                issues.append(f"Found NaN at path: {path}")
            elif np.isinf(value):
                issues.append(f"Found Inf at path: {path}")
    
    check_recursive(obj)
    return issues


if __name__ == "__main__":
    # Self-test
    import json
    
    if not NUMPY_AVAILABLE:
        print("⚠️  NumPy not available, testing with pure Python types only")
        test_data = {
            "accuracy": 0.85,
            "precision": float('nan'),
            "recall": float('inf'),
            "f1_score": 0.75,
            "valid": 42
        }
    else:
        test_data = {
            "accuracy": 0.85,
            "precision": np.nan,
            "recall": float('inf'),
            "f1_score": np.float64(0.75),
            "confusion_matrix": np.array([[100, 20], [10, 70]]),
            "nested": {
                "score": np.nan,
                "valid": 42
            }
        }
    
    print("Original data issues:")
    for issue in validate_json_safe(test_data):
        print(f"  - {issue}")
    
    print("\nSanitized data:")
    sanitized = sanitize_dict_for_json(test_data)
    print(json.dumps(sanitized, indent=2))
    
    print("\nValidation after sanitization:")
    issues_after = validate_json_safe(sanitized)
    if not issues_after:
        print("  ✅ All clear!")
    else:
        for issue in issues_after:
            print(f"  - {issue}")
