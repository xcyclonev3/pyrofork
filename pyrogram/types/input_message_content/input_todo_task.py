#  Pyrogram - Telegram MTProto API Client Library for Python
#  Copyright (C) 2022-present Mayuri-Chan <https://github.com/Mayuri-Chan>
#
#  This file is part of Pyrogram.
#
#  Pyrogram is free software: you can redistribute it and/or modify
#  it under the terms of the GNU Lesser General Public License as published
#  by the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  Pyrogram is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU Lesser General Public License for more details.
#
#  You should have received a copy of the GNU Lesser General Public License
#  along with Pyrogram.  If not, see <http://www.gnu.org/licenses/>.

from ..object import Object


class InputTodoTask(Object):
    """Contains information about a todo task.

    Parameters:
        title (``str``):
            Title of the task.

        entities (List of :obj:`~pyrogram.types.MessageEntity`):
            Entities in the title of the task.

        id (``int``, *optional*):
            Unique identifier of the task, positive and unique among the tasks of the checklist. By default, tasks are
            numbered in order. When editing a checklist, a task keeps its completion with its id: give new tasks ids
            the checklist never had.
    """

    def __init__(self, *, title: str, entities: list = None, id: int = None):
        super().__init__()

        self.title = title
        self.entities = entities
        self.id = id
