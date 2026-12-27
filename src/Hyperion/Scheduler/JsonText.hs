{-# LANGUAGE DerivingStrategies #-}

-- | JSON values kept as their text.
module Hyperion.Scheduler.JsonText
  ( JsonText
  , toJsonText
  , parseJsonText
  ) where

import Control.DeepSeq          (NFData)
import Data.Aeson               (FromJSON (..), ToJSON (..))
import Data.Aeson               qualified as Aeson
import Data.Aeson.Encoding      (unsafeToEncoding)
import Data.ByteString.Builder  (shortByteString)
import Data.ByteString.Lazy     qualified as LazyByteString
import Data.ByteString.Short    (ShortByteString, fromShort, toShort)
import Data.Maybe               (fromMaybe)
import Data.Text                qualified as Text
import Data.Text.Encoding       (decodeUtf8)

-- | A JSON value, as the text that stands for it in a file. To write it, or to
-- compare two, is to go through some hundred bytes; an 'Aeson.Value' is a tree
-- with a node for each number and name, and takes several times the memory. This
-- is for values that are written and compared far more often than they are looked
-- into.
--
-- A type that holds one is written fast only if its 'ToJSON' instance defines
-- 'toEncoding', as one derived by way of 'GHC.Generics.Generically' does. The
-- default 'toEncoding' uses 'toJSON', which has to parse the text.
--
-- A value has the same text whenever it is made from the same data, and after it
-- was written here and read back: 'toJsonText' is the only way to make a text, and
-- it sorts the names in each object. So a key from a file of statistics is found.
--
-- It is not true of all values that aeson holds as equal: 1.0 read from a file and
-- 1 are equal, and have different texts. The scheduler's own files cannot run into
-- this. Every key in them was written by 'toJsonText', and the form that it gives a
-- number is one that reading and writing again does not change. In a file that was
-- edited by hand or rewritten by another program, a key may not be found.
newtype JsonText = MkJsonText ShortByteString
  deriving newtype (Eq, Ord, NFData)

-- | The text itself.
instance Show JsonText where
  showsPrec _ (MkJsonText text) =
    showString $ Text.unpack $ decodeUtf8 $ fromShort text

-- | By way of an 'Aeson.Value', whose objects are sorted by name. The encoding of
-- a type need not be, and then a value would not have the same text after it was
-- read from a file.
toJsonText :: ToJSON a => a -> JsonText
toJsonText =
  MkJsonText . toShort . LazyByteString.toStrict . Aeson.encode . toJSON

-- | 'Nothing' if the value is not one of the type.
parseJsonText :: FromJSON a => JsonText -> Maybe a
parseJsonText (MkJsonText text) = Aeson.decodeStrict $ fromShort text

instance ToJSON JsonText where
  toJSON text = fromMaybe (error $ "JsonText: not JSON: " <> show text) $
    parseJsonText text
  toEncoding (MkJsonText text) = unsafeToEncoding $ shortByteString text

instance FromJSON JsonText where
  parseJSON = pure . toJsonText @Aeson.Value
