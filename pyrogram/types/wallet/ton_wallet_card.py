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


from typing import List, Optional

import pyrogram
from pyrogram import raw, types
from ..object import Object


class TonWalletCardSticker(Object):
    """A sticker on a TON wallet card.

    Parameters:
        position (:obj:`~pyrogram.types.MediaAreaCoordinates`):
            Position of the sticker on the card.

        nft (:obj:`~pyrogram.types.TonNft`):
            The NFT shown as the sticker.
    """

    def __init__(self, *, position: "types.MediaAreaCoordinates", nft: "types.TonNft"):
        super().__init__()

        self.position = position
        self.nft = nft


class TonWalletCard(Object):
    """A TON wallet card, which is shown on the profile page of a user to everyone.

    Parameters:
        address (``str``):
            Address of the wallet.

        amount (``str``):
            Balance of the wallet, in the smallest units of the cryptocurrency, as a decimal number.

        stickers (List of :obj:`~pyrogram.types.TonWalletCardSticker`):
            Stickers placed on the card.

        background_nft_address (``str``, *optional*):
            Address of the NFT of one of the stickers, whose colors must be used for the card background; None if the
            default background must be used.
    """

    def __init__(
        self,
        *,
        client: "pyrogram.Client" = None,
        address: str,
        amount: str,
        stickers: List["TonWalletCardSticker"],
        background_nft_address: str = None
    ):
        super().__init__(client)

        self.address = address
        self.amount = amount
        self.stickers = stickers
        self.background_nft_address = background_nft_address

    @staticmethod
    def _parse(client: "pyrogram.Client", card: "raw.types.wallet.Card") -> Optional["TonWalletCard"]:
        if not isinstance(card, raw.types.wallet.Card):
            return None

        return TonWalletCard(
            address=card.address,
            amount=str(card.balance),
            stickers=types.List(
                TonWalletCardSticker(
                    position=types.MediaAreaCoordinates._parse(sticker.coordinates),
                    nft=types.TonNft._parse(client, sticker.nft)
                )
                for sticker in card.stickers or []
            ),
            background_nft_address=card.bg_nft_item.address if card.bg_nft_item else None,
            client=client
        )
