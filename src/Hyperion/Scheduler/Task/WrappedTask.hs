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
  -- | A hash of the task's resolver, when the task was wrapped with others that
  -- share it ('Hyperion.Scheduler.Task.Task.wrapTaskOf'): one thunk for all of
  -- them, so it is computed once. Tasks of one type with the same hash have the
  -- same resolver, which lets 'Hyperion.Scheduler.Stats.writeTaskRecords'
  -- encode each distinct resolver once (bootstrap-compute #1697). 'Nothing'
  -- when not known.
  , resolverHash :: Maybe ByteString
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
wrapTask t = wrapTaskWithHash (hashBase64SafeByteString (typeRepFingerprint (typeOf t), t)) t

-- | A WrappedTask with the given hash, which must be what 'wrapTask' would
-- hash: a function of the task's type and of all of its contents (see
-- 'Hyperion.Scheduler.Task.Task.wrapTaskOf', which hashes the resolver that a
-- chain's tasks share once, not once per task).
wrapTaskWithHash :: IsTask a => ByteString -> a -> WrappedTask
wrapTaskWithHash h t = MkWrappedTask
  { task         = t
  , hash         = h
  , shape        = taskShape t
  , resolverHash = Nothing
  }

-- | 'wrapTaskWithHash' for a task whose resolver has the given hash (see
-- 'resolverHash'), which must be a function of the resolver alone.
wrapTaskWithResolverHash :: IsTask a => ByteString -> ByteString -> a -> WrappedTask
wrapTaskWithResolverHash rh h t = MkWrappedTask
  { task         = t
  , hash         = h
  , shape        = taskShape t
  , resolverHash = Just rh
  }
