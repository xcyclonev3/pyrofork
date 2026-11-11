#  Pyrogram - Telegram MTProto API Client Library for Python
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

from typing import List, Optional, Union

import pyrogram
from pyrogram import enums, raw, types, utils
from .raw_media_edit import edit_raw_media


async def text_with_entities(
    client: "pyrogram.Client",
    text: str,
    parse_mode: Optional["enums.ParseMode"],
    entities: List["types.MessageEntity"]
) -> "raw.types.TextWithEntities":
    text, entities = (await utils.parse_text_entities(client, text, parse_mode, entities)).values()

    return raw.types.TextWithEntities(text=text, entities=entities or [])


class EditMessageChecklist:
    async def edit_message_checklist(
        self: "pyrogram.Client",
        chat_id: Union[int, str],
        message_id: int,
        title: str,
        tasks: List[Union["types.InputTodoTask", "types.TodoTask"]],
        entities: List["types.MessageEntity"] = None,
        can_append: bool = False,
        can_complete: bool = False,
        parse_mode: Optional["enums.ParseMode"] = None,
        reply_markup: "types.InlineKeyboardMarkup" = None,
        business_connection_id: str = None
    ) -> "types.Message":
        """Edit a checklist (todo list).

        The whole checklist is replaced: its title, its tasks and whether other users can add tasks or complete them.

        .. include:: /_includes/usable-by/users-bots.rst

        Parameters:
            chat_id (``int`` | ``str``):
                Unique identifier (int) or username (str) of the target chat.
                For your personal cloud (Saved Messages) you can simply use "me" or "self".
                For a contact that exists in your Telegram address book you can use his phone number (str).
                You can also use chat public link in form of *t.me/<username>* (str).

            message_id (``int``):
                Identifier of the message with the checklist.

            title (``str``):
                New title of the checklist; 1-255 characters after entities parsing.

            tasks (List of :obj:`~pyrogram.types.InputTodoTask` | :obj:`~pyrogram.types.TodoTask`):
                New tasks of the checklist; 1-30 tasks of 1-100 characters after entities parsing.
                Tasks are told apart by their identifier. A :obj:`~pyrogram.types.TodoTask`, like the ones of
                *message.todo.tasks*, keeps its identifier, so it stays the same task, done or not, and its title is
                sent as it is, with its entities. An :obj:`~pyrogram.types.InputTodoTask` is a new task, with its
                own *id* or numbered after the largest identifier in the list. A new task with the identifier of a
                task the checklist had takes its place, done or not: give new tasks identifiers it never had.

            entities (List of :obj:`~pyrogram.types.MessageEntity`, *optional*):
                List of special entities that appear in the title, which can be specified instead of *parse_mode*.

            can_append (``bool``, *optional*):
                True, if other users can add tasks to the checklist.

            can_complete (``bool``, *optional*):
                True, if other users can mark tasks as done or not done in the checklist.

            parse_mode (:obj:`~pyrogram.enums.ParseMode`, *optional*):
                By default, texts are parsed using both Markdown and HTML styles.
                You can combine both syntaxes together.
                For the title and the titles of new tasks (:obj:`~pyrogram.types.InputTodoTask`).

            reply_markup (:obj:`~pyrogram.types.InlineKeyboardMarkup`, *optional*):
                An InlineKeyboardMarkup object; for bots only.

            business_connection_id (``str``, *optional*):
                Unique identifier of the business connection on behalf of which the message was sent;
                for business bots only: bots can edit only the checklists they sent on behalf of a business account.

        Returns:
            :obj:`~pyrogram.types.Message`: On success, the edited message is returned.
            Its topic isn't read, so *topic* isn't set, only *message_thread_id* and *is_topic_message*.

        Example:
            .. code-block:: python

                from pyrogram import enums
                from pyrogram.types import InputTodoTask

                # Replace the tasks with new ones, whose identifiers the checklist never had
                await app.edit_message_checklist(
                    chat_id, message_id, "Groceries",
                    [InputTodoTask(title="Milk", id=101), InputTodoTask(title="**Fresh** bread", id=102)])

                # Add a task, keeping the others (done or not) and the rest of the checklist as they are
                todo = (await app.get_messages(chat_id, message_id)).todo
                await app.edit_message_checklist(
                    chat_id, message_id, todo.title, todo.tasks + [InputTodoTask(title="Eggs")],
                    entities=todo.entities, can_append=todo.can_append, can_complete=todo.can_complete,
                    parse_mode=enums.ParseMode.DISABLED)
        """
        tasks = list(tasks)
        ids = [getattr(task, "id", None) for task in tasks]
        last_id = max((task_id for task_id in ids if task_id is not None), default=0)
        items = []

        for task, task_id in zip(tasks, ids):
            if task_id is None:
                last_id += 1
                task_id = last_id

            # What is kept from the checklist isn't markup: its formatting comes from the entities
            task_parse_mode = enums.ParseMode.DISABLED if isinstance(task, types.TodoTask) else parse_mode

            items.append(raw.types.TodoItem(
                id=task_id,
                title=await text_with_entities(self, task.title, task_parse_mode, task.entities)
            ))

        media = raw.types.InputMediaTodo(
            todo=raw.types.TodoList(
                title=await text_with_entities(self, title, parse_mode, entities),
                list=items,
                others_can_append=can_append,
                others_can_complete=can_complete
            )
        )

        return await edit_raw_media(
            self, media,
            chat_id=chat_id,
            message_id=message_id,
            reply_markup=reply_markup,
            business_connection_id=business_connection_id
        )
