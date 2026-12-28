import ast
from typing import List, Tuple
from .base import ArchRule

class LOCRule(ArchRule):
    """Detecta archivos que exceden los límites de LOC."""
    def __init__(self, max_loc: int = 600, warning_loc: int = 400):
        self.max_loc = max_loc
        self.warning_loc = warning_loc

    def check(self, file_path: str, content: str) -> List[Tuple[int, str]]:
        lines = content.splitlines()
        loc = len(lines)
        if loc > self.max_loc:
            return [(0, f"Error: Archivo supera {self.max_loc} LOC ({loc} detectadas)")]
        elif loc > self.warning_loc:
            return [(0, f"Advertencia: Archivo supera {self.warning_loc} LOC ({loc} detectadas)")]
        return []
