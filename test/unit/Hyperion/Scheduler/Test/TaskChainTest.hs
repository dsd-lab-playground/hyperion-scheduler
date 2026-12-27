{-# LANGUAGE DataKinds                  #-}
{-# LANGUAGE DerivingStrategies         #-}
{-# LANGUAGE DuplicateRecordFields      #-}
{-# LANGUAGE GeneralizedNewtypeDeriving #-}
{-# LANGUAGE MultiParamTypeClasses      #-}
{-# LANGUAGE NoFieldSelectors           #-}
{-# LANGUAGE OverloadedRecordDot        #-}
{-# LANGUAGE OverloadedStrings          #-}
{-# LANGUAGE StaticPointers             #-}
{-# LANGUAGE TypeFamilies               #-}

-- | Unit tests of the way from keys to tasks: which tasks 'toTaskEdges' finds,
-- and when two tasks of a chain are the same.
module Hyperion.Scheduler.Test.TaskChainTest where

import Bootstrap.Build                     (Variant (..))
import Control.Exception                   (AssertionFailed (..), throwIO)
import Control.Monad                       (guard, unless)
import Control.Monad.State.Strict          (StateT (..), gets, modify')
import Data.Aeson                          (ToJSON (..), object, (.=))
import Data.Binary                         (Binary)
import Data.Map.Strict                     (Map)
import Data.Map.Strict                     qualified as Map
import Data.Set                            (Set)
import Data.Set                            qualified as Set
import Data.Void                           (Void)
import Hyperion                            (Dict (..), Static (..))
import Hyperion.Scheduler.StatKey          (ToFileStatKey)
import Hyperion.Scheduler.Task.HasConfig   (HasConfig (..))
import Hyperion.Scheduler.Task.Task        (DepKeys, ListTaskKey (..),
                                            TaskKey (..), TaskKind (..))
import Hyperion.Scheduler.Task.TaskLink    (HasTaskChain (..), TaskChain (..),
                                            TaskLink (..), emptyTaskChain,
                                            toTaskEdges)
import Hyperion.Scheduler.Task.WrappedTask (WrappedTask)
import Hyperion.Scheduler.TaskFiles        (TaskFilesT)

check :: String -> Bool -> IO ()
check name ok = do
  unless ok $ throwIO $ AssertionFailed $ "TaskChainTest: " <> name
  putStrLn $ "ok: " <> name

-- * Which tasks are found

-- | A layer of the graph, and a number in it.
type Vertex = (Int, Int)

-- | A pseudorandom graph. A vertex needs some of its own layer, of the next
-- and of the one after, so that it can be reached by several routes, and from
-- itself: a graph of real tasks has no cycles, but the walk must end anyway.
data Graph = MkGraph
  { seed        :: Int
  , width       :: Int
  , numLayers   :: Int
  , percentDone :: Int
  }

randomGraph :: Int -> Graph
randomGraph seed = MkGraph
  { seed
  , width       = 1 + randomBelow 30 [seed, 1]
  , numLayers   = 1 + randomBelow 5 [seed, 2]
  , percentDone = [0, 10, 30, 60] !! randomBelow 4 [seed, 3]
  }

-- | A number below n that depends only on the list.
randomBelow :: Int -> [Int] -> Int
randomBelow n = (`mod` n) . (`div` 65536) . foldl (\h x -> next (h * 31 + x)) 17
  where
    next x = (x * 1103515245 + 12345) `mod` 2147483648

isDone :: Graph -> Vertex -> Bool
isDone g (layer, i) = randomBelow 100 [g.seed, 4, layer, i] < g.percentDone

-- | What a vertex needs, in its own layer, the next, and the one after.
needs :: Graph -> Vertex -> [[Int]]
needs g (layer, i)
  | layer >= g.numLayers = [[], [], []]
  | otherwise            = [some 5 2, some 6 5, some 7 3]
  where
    some salt most =
      [ randomBelow g.width [g.seed, salt, layer, i, j]
      | j <- [1 .. randomBelow (most + 1) [g.seed, salt + 3, layer, i]]
      ]

-- | The chain of a layer. It has no end: the walk must stop by itself.
-- The state collects the vertices whose files were looked up. The walk fails
-- when it comes back to one that is not done: it could go on without end.
layerChain :: Graph -> Int -> TaskChain (StateT (Set Vertex) Maybe) Int Vertex
layerChain g layer = TaskNode link $
  TaskMerge (layerChain g layer) $
  TaskMerge (layerChain g (layer + 1)) $
  TaskMerge (layerChain g (layer + 2)) emptyTaskChain
  where
    link = MkTaskLink
      { toTask       = (layer,)
      , checkCreated = \i -> do
          let done = isDone g (layer, i)
          again <- gets $ Set.member (layer, i)
          guard $ done || not again
          modify' $ Set.insert (layer, i)
          pure done
      , dependencies = \i -> Set.fromList $ concat $
          zipWith map [VLeft, VRight . VLeft, VRight . VRight . VLeft] $
          needs g (layer, i)
      }

-- | The definition: from the root, follow the needs of all that is not done.
-- Returns the edges between tasks to do, and all vertices reached.
expected :: Graph -> Vertex -> (Map Vertex (Set Vertex), Set Vertex)
expected g root = (Map.fromSet edges $ Set.filter (not . isDone g) reached, reached)
  where
    reached = go Set.empty [root]
    go seen [] = seen
    go seen (v : vs)
      | v `Set.member` seen = go seen vs
      | isDone g v          = go (Set.insert v seen) vs
      | otherwise           = go (Set.insert v seen) (neededBy v <> vs)
    edges = Set.fromList . filter (not . isDone g) . neededBy
    neededBy v@(layer, _) =
      [ (layer + offset, i) | (offset, is) <- zip [0 ..] (needs g v), i <- is ]

-- * When two tasks are the same

newtype FirstKey = MkFirstKey Int
  deriving newtype (Eq, Ord, Show, Binary, ToJSON)

-- | Has the same bytes as a 'FirstKey'.
newtype SecondKey = MkSecondKey Int
  deriving newtype (Eq, Ord, Show, Binary, ToJSON)

newtype Precision = MkPrecision Int
  deriving newtype (Eq, Ord, Binary, ToJSON)

newtype Resolver = MkResolver Int
  deriving newtype (Eq, Ord, Binary)

instance HasConfig Precision Precision where
  toConfig = id

type instance DepKeys FirstKey = '[]
type instance DepKeys SecondKey = '[]

instance ToFileStatKey FirstKey

instance TaskKey FirstKey where
  type OutKey FirstKey = Void
  type TaskConfig FirstKey = Precision
  taskKind = NoOpTask $ \_ -> pure ()

instance TaskKey SecondKey where
  type OutKey SecondKey = Void
  type TaskConfig SecondKey = Precision
  taskKind = NoOpTask $ \_ -> pure ()

instance Static (Binary FirstKey) where closureDict = static Dict
instance Static (Binary SecondKey) where closureDict = static Dict
instance Static (Binary Precision) where closureDict = static Dict
instance Static (Binary Resolver) where closureDict = static Dict
instance Static (TaskKey FirstKey) where closureDict = static Dict
instance Static (TaskKey SecondKey) where closureDict = static Dict

chainTask
  :: HasTaskChain (TaskFilesT IO) Resolver Precision k
  => Resolver -> Precision -> k -> WrappedTask
chainTask resolver precision key =
  case taskChain @(TaskFilesT IO) resolver precision of
    TaskNode link _ -> link.toTask key
    _               -> error "the chain of a key is a node"

runTest :: IO ()
runTest = do
  let
    graphs = map randomGraph [1 .. 2000]
    walk g = runStateT (toTaskEdges (layerChain g 0) 0) Set.empty
    walks = [ (result, expected g (0, 0)) | g <- graphs, Just result <- [walk g] ]
  check "the test's graphs have tasks that several tasks need, and done ones" $
    or [ length (concatMap Set.toList edges) > Map.size edges && any (isDone g) reached
       | g <- graphs, let (edges, reached) = expected g (0, 0) ]
  check "toTaskEdges looks up a task that is not done only once" $
    length walks == length graphs
  check "toTaskEdges finds all that is not done, with what it needs" $
    and [ fst found == fst wanted | (found, wanted) <- walks ]
  check "toTaskEdges looks up what it reaches, and nothing else" $
    and [ snd found == snd wanted | (found, wanted) <- walks ]

  let a = MkFirstKey 1
      b = MkFirstKey 2
      named = MkListTaskKey (Just "parts")
      lists = [named [a, b], named [b, a], named [a, b, b], named [a],
               MkListTaskKey Nothing [a, b], named [a, a]]
  check "a list hash distinguishes its tag, order, repetitions, keys and prefix" $
    Set.size (Set.fromList [taskKeyHash prefix k | k <- lists, prefix <- ["x", "y"]])
      == 2 * length lists

  let task = chainTask (MkResolver 1) (MkPrecision 1) (MkFirstKey 1)
  check "tasks with equal contents are the same" $
    task == chainTask (MkResolver 1) (MkPrecision 1) (MkFirstKey 1)
  check "tasks with different keys differ" $
    task /= chainTask (MkResolver 1) (MkPrecision 1) (MkFirstKey 2)
  check "tasks with different resolvers differ" $
    task /= chainTask (MkResolver 2) (MkPrecision 1) (MkFirstKey 1)
  check "tasks with different configs differ" $
    task /= chainTask (MkResolver 1) (MkPrecision 2) (MkFirstKey 1)
  check "tasks of different types with the same bytes differ" $
    task /= chainTask (MkResolver 1) (MkPrecision 1) (MkSecondKey 1)

  check "the JSON of a task has its config and key, and not its resolver" $
    toJSON task == object ["config" .= MkPrecision 1, "key" .= MkFirstKey 1]
