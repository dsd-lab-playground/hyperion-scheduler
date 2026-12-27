{-# LANGUAGE OverloadedStrings #-}

-- | A value has the same 'JsonText' however its type orders the fields, and after it
-- was written to a file and read again: the statistics of earlier runs are found by
-- it.
module Hyperion.Scheduler.Test.JsonTextTest where

import Control.Exception             (AssertionFailed (..), throwIO)
import Control.Monad                 (unless)
import Data.Aeson                    (ToJSON (..), (.=))
import Data.Aeson                    qualified as Aeson
import Data.Text                     (Text)
import Hyperion.Scheduler.JsonText   (JsonText, parseJsonText, toJsonText)

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

-- | Its encoding does not have the names in order, like that of a record whose
-- 'ToJSON' instance is derived by way of 'GHC.Generics.Generically'.
data Unsorted = MkUnsorted

instance ToJSON Unsorted where
  toJSON _     = Aeson.object ["b" .= oddNumbers, "a" .= oddText]
  toEncoding _ = Aeson.pairs $ "b" .= oddNumbers <> "a" .= oddText

oddNumbers :: [Double]
oddNumbers = [0.1, 1, 1e22, -2.5e-300, 1 / 3]

oddText :: Text
oddText = "\"\\\n\955 \128512"

runTest :: IO ()
runTest = do
  let
    text = toJsonText MkUnsorted
    writtenAndRead = Aeson.decode (Aeson.encode text) :: Maybe JsonText
  expect "the text does not depend on the order in which a type writes its fields" $
    text == toJsonText (toJSON MkUnsorted)
      && Aeson.encode text == Aeson.encode (toJSON MkUnsorted)
  expect "a value has the same text after it was written and read" $
    writtenAndRead == Just text
  expect "its value is the one it was made from" $
    toJSON text == toJSON MkUnsorted
  expect "a value of the type is parsed" $
    parseJsonText (toJsonText oddNumbers) == Just oddNumbers
  expect "a value of another type is not" $
    parseJsonText (toJsonText oddText) == (Nothing :: Maybe [Double])
  putStrLn "All JsonText tests passed."
