"""
Copyright (C) 2026 Fabio Mazza

This file is part of GTFS-GTT-UpdateSaver.

GTFS-GTT-UpdateSaver is free software: you can redistribute it and/or modify
it under the terms of the GNU Lesser General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

GTFS-GTT-UpdateSaver is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the 
GNU Lesser General Public License for more details.

You should have received a copy of the GNU Lesser General Public License
along with GTFS-GTT-UpdateSaver.  If not, see <http://www.gnu.org/licenses/>.
"""


from threading import Lock

from typing import Generic, TypeVar

T = TypeVar("T")

class DataCollector(Generic[T]):
    def __init__(self, name:str, init:T) -> None:
        self.name:str  = name
        self.nwritten:int = 0
        self.lock = Lock()
        self.data:T = init

    def __repr__(self) -> str:
        return f"DataCollector({self.name}, nwritten: {self.nwritten})"

    def add_written(self,nadd:int):
        self.nwritten += nadd

    def set_written(self, nwritten:int):
        self.nwritten = nwritten
    
    def nwritten_equals(self, nels:int):
        return self.nwritten == nels

    def set_data(self, data: T):
        self.data = data
