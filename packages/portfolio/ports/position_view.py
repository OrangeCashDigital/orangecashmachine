# -*- coding: utf-8 -*-
"""
portfolio/ports/position_view.py
===================================

Re-exportación canónica de PositionViewPort desde shared.contracts.boundaries
para evitar duplicación de símbolos (ARCH-007 / SSOT).
"""

from __future__ import annotations

from shared.contracts.boundaries import PositionViewPort

__all__ = ["PositionViewPort"]
