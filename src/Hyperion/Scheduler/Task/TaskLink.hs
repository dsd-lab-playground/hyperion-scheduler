{-# LANGUAGE DataKinds             #-}
{-# LANGUAGE DerivingStrategies    #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE GADTs                 #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE OverloadedStrings     #-}
{-# LANGUAGE StaticPointers        #-}
{-# LANGUAGE UndecidableInstances  #-}

module Hyperion.Scheduler.Task.TaskLink where

import Bootstrap.Build                     (Variant (..))
import Data.Aeson                          (ToJSON (..))
import Data.Binary                         (Binary)
import Data.Map.Strict                     (Map)
import Data.Map.Strict                     qualified as Map
import Data.Maybe                          (catMaybes)
import Data.Set                            (Set)
import Data.Set                            qualified as Set
import Data.Tree                           (Tree)
import Data.Tree                           qualified as Tree
import Data.Typeable                       (Typeable)
import Data.Void                           (Void)
import GHC.Conc                            (par)
import Hyperion.OsPath                     (OsPath)
import Hyperion.Scheduler.Task.IsTask      (IsTask (..), filesOnlyShape)
import Hyperion.Scheduler.Task.WrappedTask (WrappedTask, wrapTask)
import Hyperion.Scheduler.TaskFiles        (MonadTaskFiles (..))

-- | What a chain needs of one key: whether its task is already done, and the
-- keys it depends on. One value, so that both can come from one evaluation.
data Links m d = MkLinks
  { checkCreated :: m Bool
  , outputs      :: [OsPath]
    -- ^ The paths 'checkCreated' asks about. Evaluating them does its pure
    -- work, so that it can be done in parallel, ahead of 'checkCreated'; and
    -- they can be asked at once ('askAhead').
  , dependencies :: Set d
  }

data TaskLink m k d t = MkTaskLink
  { links  :: k -> Links m d
  , toTask :: k -> t
  } deriving (Functor)

emptyTaskLink :: Applicative m => TaskLink m (Variant '[]) Void t
emptyTaskLink = MkTaskLink
  { links  = const MkLinks { checkCreated = pure True, outputs = [], dependencies = Set.empty }
  , toTask = error "absurd"
  }

data TaskChain m k t where
  TaskNil   :: TaskChain m Void t
  TaskNode  :: TaskLink m k d t -> TaskChain m d t -> TaskChain m k t
  TaskMerge :: TaskChain m k t -> TaskChain m (Variant ks) t -> TaskChain m (Variant (k ': ks)) t

emptyTaskChain :: Applicative m => TaskChain m (Variant '[]) t
emptyTaskChain = TaskNode emptyTaskLink TaskNil

class HasTaskChain m r c k where
  taskChain :: r -> c -> TaskChain m k WrappedTask

instance Applicative m => HasTaskChain m r c (Variant '[]) where
  taskChain _ _ = emptyTaskChain

instance (HasTaskChain m r c k, HasTaskChain m r c (Variant ks)) => HasTaskChain m r c (Variant (k ': ks)) where
  taskChain resolver cfg = TaskMerge (taskChain resolver cfg) (taskChain resolver cfg)

newtype ListTask k = MkListTask { keys :: [k] }
  deriving newtype (Binary, ToJSON, Eq, Ord)

instance (Eq k, Ord k, ToJSON k, Typeable k) => IsTask (ListTask k) where
  -- A pure grouping node: it performs no computation, so there is nothing to
  -- record or estimate.
  taskShape _        = filesOnlyShape Set.empty Set.empty
  taskMaxThreads _ _ = 0
  taskMinThreads _ _ = 0
  taskTag _          = Nothing
  taskClosure _      = Nothing

listTaskLink :: (Ord k, Applicative m) => TaskLink m [k] k (ListTask k)
listTaskLink = MkTaskLink
  { links  = \ks -> MkLinks { checkCreated = pure False, outputs = [], dependencies = Set.fromList ks }
  , toTask = MkListTask
  }

instance (Ord k, Typeable k, Binary k, ToJSON k, Applicative m, HasTaskChain m r c k) => HasTaskChain m r c [k] where
  taskChain resolver cfg = TaskNode (wrapTask <$> listTaskLink) (taskChain resolver cfg)

instance (Ord k, Typeable k, Binary k, ToJSON k, Applicative m, HasTaskChain m r c k) => HasTaskChain m r c (Set k) where
  taskChain resolver cfg = TaskNode (wrapTask <$> contramapKey Set.toList listTaskLink) (taskChain resolver cfg)

pairTaskLink
  :: (Ord k, Ord k', Applicative m)
  => TaskLink m (k, k') (Variant '[k, k']) (ListTask (k, k'))
pairTaskLink = MkTaskLink
  { links  = \(k, k') -> MkLinks { checkCreated = pure False, outputs = [], dependencies = Set.fromList [VLeft k, VRight (VLeft k')] }
  , toTask = \key -> MkListTask [key]
  }

instance
  ( Ord k
  , Ord k'
  , Typeable k
  , Typeable k'
  , Binary k
  , Binary k'
  , ToJSON k
  , ToJSON k'
  , Applicative m
  , HasTaskChain m r c k
  , HasTaskChain m r c k'
  ) => HasTaskChain m r c (k, k') where
  taskChain resolver cfg = TaskNode (wrapTask <$> pairTaskLink) (taskChain resolver cfg)

contramapKey :: (k' -> k) -> TaskLink m k d t -> TaskLink m k' d t
contramapKey f taskLink =
  MkTaskLink
    { links  = taskLink.links . f
    , toTask = taskLink.toTask . f
    }

-- | Turn a TaskChain into a tree of tasks. Don't use this function!
{-# DEPRECATED toTaskTree "This function is slow, use Hyperion.Scheduler.Task.TaskMap.toTaskEdges instead!" #-}
toTaskTree :: Monad m => TaskChain m k t -> k -> m (Maybe (Tree t))
toTaskTree TaskNil _ = error "absurd"
toTaskTree (TaskNode link chain) key = do
  let l = link.links key
  created <- l.checkCreated
  if created
    then pure Nothing
    else do
    deps <- mapM (toTaskTree chain) (Set.toList l.dependencies)
    pure $ Just $ Tree.Node (link.toTask key) (catMaybes deps)
toTaskTree (TaskMerge c1 c2) key = case key of
  VLeft k   -> toTaskTree c1 k
  VRight ks -> toTaskTree c2 ks

-- | Turn a TaskChain into a map from tasks to Sets of dependencies. This is
-- preferred over toTaskTree for performance reasons.
--
-- The map holds every task reachable from the key through tasks that are not
-- created ('checkCreated'), each with its dependencies that are not created.
-- It is built one level at a time (bootstrap-compute #1579): for the tasks
-- found at the last level, their dependencies' tasks (for a 'WrappedTask', its
-- hash) and lists are made in parallel (with @+RTS -N@), then each dependency
-- new to the map is prepared in parallel ('prepare': its output paths), the
-- level's output files are asked for at once ('askAhead', bootstrap-compute
-- #1742), and then, one at a time and in order, each is checked
-- ('checkCreated') and added. The
-- map is the same as a depth-first walk's: a task is checked only if it is
-- not in the map yet, and the map's order is the tasks' order.
toTaskEdges :: forall m k t . (MonadTaskFiles m, Ord t) => TaskChain m k t -> k -> m (Map t (Set t))
toTaskEdges chain initialKey = edgesFrom (visit chain initialKey)

-- | 'toTaskEdges' for each of the keys, one map each, in order. The keys' own
-- tasks, dependencies and preparations are sparked a few hundred keys ahead,
-- since each is new to its map (blocks_3d's placeholders are replaced by
-- thousands of small maps, one a key).
toTaskEdgesList :: forall m k t . (MonadTaskFiles m, Ord t) => TaskChain m k t -> [k] -> m [Map t (Set t)]
toTaskEdgesList chain keys = do
  foldr sparkRoot () (take ahead visits) `seq` pure ()
  concat <$> mapM batch (chunksOf ahead (zip visits (map Just (drop ahead visits) ++ repeat Nothing)))
  where
    ahead = 256
    visits = map (visit chain) keys
    -- #1742: the keys' own outputs, asked for at once, a batch at a time
    batch vs = askAhead (concatMap ((.outputs) . fst) vs) >> mapM one vs
    one (v, next) = do
      maybe () (`sparkRoot` ()) next `seq` pure ()
      edgesFrom v
    sparkRoot v r = (compare v.task v.task `seq` prepare v `seq` length v.dependencies) `par` r

edgesFrom :: forall m t . (MonadTaskFiles m, Ord t) => Visit m t -> m (Map t (Set t))
edgesFrom root = do
  created <- root.checkCreated
  if created
    then pure Map.empty
    else levels (Map.singleton root.task Set.empty) [root]
  where
    levels :: Map t (Set t) -> [Visit m t] -> m (Map t (Set t))
    levels taskMap [] = pure taskMap
    levels taskMap frontier = do
      -- the frontier's dependencies and their tasks, in parallel
      let children = map (.dependencies) frontier
      inParallel [ length cs `seq` foldr (\c r -> compare c.task c.task `seq` r) () cs | cs <- children ] `seq` pure ()
      -- the dependencies not in the map, each once, in order
      let candidates = distinctNew taskMap (concat children)
      inParallel [ prepare c | c <- candidates ] `seq` pure ()
      askAhead (concatMap (.outputs) candidates)
      createdFlags <- mapM (.checkCreated) candidates
      let new = [ c | (c, False) <- zip candidates createdFlags ]
          withNew = foldl' (\acc c -> Map.insert c.task Set.empty acc) taskMap new
          linked = foldl' (\acc (v, cs) -> Map.insert v.task (Set.fromList [ c.task | c <- cs, Map.member c.task withNew ]) acc)
                     withNew (zip frontier children)
      levels linked new
    distinctNew taskMap = go Set.empty
      where
        go _ [] = []
        go seen (c : cs)
          | Map.member c.task taskMap || Set.member c.task seen = go seen cs
          | otherwise = c : go (Set.insert c.task seen) cs

-- | Evaluate the values in parallel (in chunks, with @+RTS -N@) and wait for
-- all of them. Idle capabilities take the oldest sparks, the first chunks, so
-- this thread works from the last chunk back: otherwise both start at the
-- front and most sparks fizzle.
inParallel :: [()] -> ()
inParallel xs = foldr par () chunks `seq` foldl' (flip seq) () (reverse chunks)
  where
    chunks = map (foldr seq ()) (chunksOf 32 xs)

chunksOf :: Int -> [a] -> [[a]]
chunksOf n ys = case splitAt n ys of
  ([], _)   -> []
  (c, rest) -> c : chunksOf n rest

-- | A key of a chain, resolved lazily: its task, whether it is created, its
-- dependencies, and the output files 'checkCreated' asks about. Each field is
-- evaluated at most once.
data Visit m t = MkVisit
  { task         :: t
  , checkCreated :: m Bool
  , outputs      :: [OsPath]
  , dependencies :: [Visit m t]
  }

-- | Evaluating it does the pure work of the key's 'checkCreated': its paths.
prepare :: Visit m t -> ()
prepare v = foldr seq () v.outputs

visit :: TaskChain m k t -> k -> Visit m t
visit TaskNil _ = error "absurd"
visit (TaskNode link rest) key = MkVisit
  { task         = link.toTask key
  , checkCreated = l.checkCreated
  , outputs      = l.outputs
  , dependencies = map (visit rest) (Set.toList l.dependencies)
  }
  where
    l = link.links key
visit (TaskMerge c1 c2) key = case key of
  VLeft k   -> visit c1 k
  VRight ks -> visit c2 ks
