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


from .answer_widget_query import AnswerWidgetQuery
from .edit_message_widget_data import EditMessageWidgetData
from .edit_shared_widget_data import EditSharedWidgetData
from .send_shared_widget import SendSharedWidget
from .send_widget import SendWidget


class Widgets(
    AnswerWidgetQuery,
    EditMessageWidgetData,
    EditSharedWidgetData,
    SendSharedWidget,
    SendWidget
):
    pass
