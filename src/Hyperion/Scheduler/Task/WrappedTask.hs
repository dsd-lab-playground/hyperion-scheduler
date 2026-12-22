{-# LANGUAGE DefaultSignatures         #-}
{-# LANGUAGE DeriveAnyClass            #-}
{-# LANGUAGE DuplicateRecordFields     #-}
{-# LANGUAGE ExistentialQuantification #-}
{-# LANGUAGE GADTs                     #-}
{-# LANGUAGE NoFieldSelectors          #-}
{-# LANGUAGE OverloadedRecordDot       #-}
{-# LANGUAGE StaticPointers            #-}
{-# LANGUAGE TypeFamilies              #-}

module Hyperion.Scheduler.Task.WrappedTask where

import Data.Aeson                     (ToJSON (..))
import Data.Binary                    (Binary (..))
import Data.BinaryHash                (hashBase64SafeByteString)
import Data.ByteString                (ByteString)
import Data.Typeable                  (typeOf, typeRepFingerprint)
import Hyperion.Scheduler.Task.IsTask (IsTask (..), TaskShape)

-- | A general container for an instance of IsTask and
-- CanRemoteRunTask. We include a ByteString hash for quick
-- comparisons, so that data structures like Set's and Map's are
-- reasonably performant.
--
-- WARNING: If two different tasks ever have the same hash, this could
-- lead to undefined behavior.
data WrappedTask = forall a . IsTask a => MkWrappedTask
  { task  :: a
  -- Cache some values computed from task
  , hash  :: ByteString
  -- Computed once here: building it traverses the dependencies and projects
  -- the stat key.
  , shape :: TaskShape
  }

instance Eq WrappedTask where
  x == y = x.hash == y.hash

instance Ord WrappedTask where
  compare x y = compare x.hash y.hash

--instance Show WrappedTask where
--  show (MkWrappedTask h i _) = concat
--    [ "MkWrappedTask "
--    , case i.tag of
--        Nothing -> "Nothing"
--        Just t' -> Text.unpack t'
--    , " "
--    , show (i.runtime 1)
--    , " \""
--    , ByteString.unpack h
--    , "\""
--    ]

instance ToJSON WrappedTask where
  toJSON (MkWrappedTask {task = t}) = toJSON t

instance IsTask WrappedTask where
  taskShape t = t.shape
  taskMaxThreads stage (MkWrappedTask { task = t }) = taskMaxThreads stage t
  taskMinThreads stage (MkWrappedTask { task = t }) = taskMinThreads stage t
  taskDefaultPriority (MkWrappedTask { task = t }) = taskDefaultPriority t
  taskTag (MkWrappedTask { task = t }) = taskTag t
  taskClosure (MkWrappedTask { task = t }) = taskClosure t
  taskIsPlaceholder (MkWrappedTask { task = t }) = taskIsPlaceholder t
  taskPlaceholderKey (MkWrappedTask { task = t }) = taskPlaceholderKey t

-- | A smart constructor for a WrappedTask.
--
-- The hash includes the task's type: tasks of different types can have the
-- same bytes, e.g. keys with a phantom precision. The type's fingerprint
-- changes between builds, which is fine, since the hash is never saved.
wrapTask :: (IsTask a, Binary a) => a -> WrappedTask
wrapTask t =
  wrapTaskWithHash (hashBase64SafeByteString (typeRepFingerprint (typeOf t), t)) t

-- | A WrappedTask with the given hash, which must depend on the task's type
-- and on all of its contents.
wrapTaskWithHash :: IsTask a => ByteString -> a -> WrappedTask
wrapTaskWithHash hash t = MkWrappedTask
  { task  = t
  , hash  = hash
  , shape = taskShape t
  }
