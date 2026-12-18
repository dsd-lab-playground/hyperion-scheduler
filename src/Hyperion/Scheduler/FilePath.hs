{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DeriveAnyClass      #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings   #-}
{-# LANGUAGE StaticPointers      #-}
{-# LANGUAGE TypeApplications    #-}

module Hyperion.Scheduler.FilePath where

import Data.Binary               (Binary)
import Data.List                 (isPrefixOf, stripPrefix)
import GHC.Generics              (Generic)
import Hyperion                  (Dict (..), Static, WorkerAddr (..),
                                  closureDict)
import Hyperion.OsPath           (OsPath, joinPath, normalise,
                                  splitDirectories)
import Hyperion.OsString         (OsString, toString)
import Hyperion.Scheduler.Config (Config (..))

-- | VirtualFilePath is simply a file path that does not know about cluster specifics,
--   i.e. whether it belongs to a local storage on some node or to a distributed filesystem (Lustre).
-- This type is used in TaskInfo.
-- Scheduler will transform it into CLusterFilePath.
-- TODO use smth better than FilePath
--   (OsPath is the new standard: https://hackage.haskell.org/package/filepath-1.5.4.0/docs/System-OsPath.html)
data VirtualFilePath = VirtualFilePath OsPath
  deriving (Eq, Ord, Show, Binary, Generic)

instance Static (Binary VirtualFilePath) where
  closureDict = static Dict

-- | NodeLocalFilePath: absolute path to a file at the local storage on some node.
-- GlobalFilePath: absolute path to a file stored at distributed filesystem (e.g. Lustre) available from any node.
-- MirroredFilePath (bootstrap-compute #1808): absolute path to a node-local file that no node of the run holds, whose copy an
-- earlier run left in the config's 'localMirror' ('mirrorPath'); a node fetches it from there.
data ClusterFilePath = NodeLocalFilePath WorkerAddr OsPath | GlobalFilePath OsPath | MirroredFilePath OsPath
  deriving (Eq, Ord, Generic, Binary)

instance Static (Binary ClusterFilePath) where
  closureDict = static Dict

toVirtualFilePath :: ClusterFilePath -> VirtualFilePath
toVirtualFilePath (GlobalFilePath p)      = VirtualFilePath p
toVirtualFilePath (NodeLocalFilePath _ p) = VirtualFilePath p
toVirtualFilePath (MirroredFilePath p)    = VirtualFilePath p

instance Show ClusterFilePath where
  show (GlobalFilePath p) = toString $ "GlobalFilePath " <> p
  show (NodeLocalFilePath node p) = toString $ "NodeLocalFilePath "<> getAddr node <> ":" <> p
  show (MirroredFilePath p) = toString $ "MirroredFilePath " <> p

toClusterFilePath :: Config -> WorkerAddr -> VirtualFilePath -> ClusterFilePath
toClusterFilePath config node vp@(VirtualFilePath p)
  | isNodeLocal config vp = NodeLocalFilePath node p
  | otherwise = GlobalFilePath p

-- | Check if the file path is node-local or global.
isNodeLocal :: Config -> VirtualFilePath -> Bool
isNodeLocal config = \(VirtualFilePath path) -> isLocal path
  where
    isLocal = isLocalPath config

-- | bootstrap-compute #1808: where the config's 'localMirror' keeps a node-local path: the path's place under
-- 'localStoragePath', under the mirror folder. Nothing for a path that is not node-local, or without a mirror.
mirrorPath :: Config -> OsPath -> Maybe OsPath
mirrorPath config = case config.localMirror of
  Nothing     -> const Nothing
  Just mirror -> mirrorPathUnder config.localStoragePath mirror

-- | 'mirrorPath' for the given local storage path and mirror folder.
mirrorPathUnder :: OsPath -> OsPath -> OsPath -> Maybe OsPath
mirrorPathUnder localStoragePath mirror
  | null root = const Nothing
  | otherwise = \path -> case stripPrefix root (splitDirectories (normalise path)) of
      Just rest@(_ : _) -> Just (joinPath (mirror : rest))
      _                 -> Nothing
  where
    root = splitDirectories (normalise localStoragePath)

isLocalPath :: Config -> OsPath -> Bool
isLocalPath config = isUnderLocalStorage config.localStoragePath

-- | Whether the path is under the given local storage path. The master and
-- the nodes use this same test. An empty local storage path contains no
-- paths. The storage path is split once for each partial application.
isUnderLocalStorage :: OsPath -> OsPath -> Bool
isUnderLocalStorage localStoragePath
  | null root = const False
  | otherwise = \path -> root `isPrefixOf` splitDirectories (normalise path)
  where
    root = splitDirectories (normalise localStoragePath)

getAddr :: WorkerAddr -> OsString
getAddr (LocalHost a)  = a
getAddr (RemoteAddr a) = a
