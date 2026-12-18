{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE OverloadedStrings     #-}

-- | Task maps whose tasks carry their final estimates. The constructor is not
-- exported: 'mkEstimatedTaskMap' is the only way to make one, so a map passed
-- to 'Hyperion.Scheduler.RunTasks.runTasks' cannot have skipped it.
module Hyperion.Scheduler.Task.EstimatedTaskMap
  ( EstimatedTaskMap
  , estimatedTasks
  , mkEstimatedTaskMap
  ) where

import Control.DeepSeq                       (rnf)
import Control.Monad                         (unless)
import Control.Monad.Catch                   (MonadThrow, throwM)
import Data.Graph                            (flattenSCCs, stronglyConnComp)
import Data.IntMap.Strict                    qualified as IntMap
import Data.Map.Strict                       qualified as Map
import Data.Maybe                            (catMaybes)
import Data.Set                              qualified as Set
import GHC.Conc                              (par)
import Hyperion.OsString                     (showOs)
import Hyperion.Scheduler.FilePath           (VirtualFilePath (..))
import Hyperion.Scheduler.StatKey            (SizedTaskFile (..), TaskFile (..),
                                              withSize)
import Hyperion.Scheduler.Stats              (TaskAndFileStats)
import Hyperion.Scheduler.Task.EstimatedTask (EstimatedTask, estimateTask,
                                              forcePreparedStats, prepareStats,
                                              taskEstimation)
import Hyperion.Scheduler.Task.IsTask        (IsTask (..), ResourceEstimates (..), TaskEstimation (..),
                                              TaskShape (..), taskOutputPaths)
import Hyperion.Scheduler.Task.TaskMap       (InvalidTaskMap (..), TaskMap,
                                              updateTaskMap, validateTaskMap)
import Hyperion.Scheduler.TaskFiles          (MonadTaskFiles (..))
import Hyperion.Scheduler.Types              (Estimate (..), modelEstimate,
                                              schedulingEstimate)

-- | A task map made by 'mkEstimatedTaskMap'.
newtype EstimatedTaskMap a = MkEstimatedTaskMap (TaskMap (EstimatedTask a))

estimatedTasks :: EstimatedTaskMap a -> TaskMap (EstimatedTask a)
estimatedTasks (MkEstimatedTaskMap taskMap) = taskMap

-- | Validate the map, compute every task's estimates from the sizes of its
-- input files, and apply statistics. Call it once, on the final map, e.g.
-- after replacing placeholders.
--
-- Tasks are estimated in dependency order, so an input file produced by a
-- task in the map gets that task's output file info, after statistics. Any
-- other input must already be on disk, and gets its size from there.
--
-- Throws 'InvalidTaskMap' if 'validateTaskMap' rejects the map, or if an input
-- is neither produced in the map nor on disk. Then every input of every task
-- has a size.
mkEstimatedTaskMap
  :: (IsTask a, MonadTaskFiles m, MonadThrow m)
  => TaskAndFileStats -> TaskMap a -> m (EstimatedTaskMap a)
mkEstimatedTaskMap stats taskMap = do
  sparkShapes (Map.keys taskMap) `seq` pure ()
  validateTaskMap taskMap
  askAhead [ path | VirtualFilePath path <- (.path) <$> Set.toList diskInputs ]
  onDisk <- Map.fromList . catMaybes <$>
    traverse withDiskSize (Set.toList diskInputs)
  let missing = Set.filter (\i -> Map.notMember i.path onDisk) diskInputs
  unless (Set.null missing) $ throwM $ InvalidTaskMap $
    "Input files are produced by no task in the map and are not on disk: "
    <> showOs [ path | VirtualFilePath path <- (.path) <$> Set.toList missing ]
  let (estimated, _, levels) =
        foldl' estimate (Map.empty, Map.map (0,) onDisk, IntMap.empty) dependenciesFirst
  forcePreparedStats prepared `seq` sparkEstimations (IntMap.elems levels) `seq` pure ()
  pure $ MkEstimatedTaskMap $ updateTaskMap (estimated Map.!) taskMap
  where
    -- 'stronglyConnComp' lists a task after the tasks it depends on. The map
    -- is valid, so it has no cycles.
    dependenciesFirst = flattenSCCs $ stronglyConnComp
      [ (t, t, Set.toList deps) | (t, deps) <- Map.toList taskMap ]
    -- Estimate a task from the file infos known so far, and add its outputs.
    -- Its inputs are among them: the map is valid, so each produced input
    -- comes from a dependency, estimated earlier. Each known file also
    -- carries a level: 0 on disk, else one more than its producer's. A task's
    -- level is the highest of its inputs', so its estimation reads only those
    -- of lower levels ('sparkEstimations').
    estimate (!estimated, !known, !levels) t =
      ( Map.insert t t' estimated
      , Map.union known outputs
      , IntMap.insertWith (++) level [t'] levels )
      where
        t' = estimateTask prepared (knownIn known) t
        !level = foldl' (\l i -> max l (fst (knownAt known i))) 0
          (taskShape t).inputFiles
        outputs = Map.fromList
          [ (o.path, (level + 1, o)) | o <- Set.toList (taskEstimation t').outputs ]
    prepared = prepareStats stats [ taskShape t | t <- Map.keys taskMap ]
    knownIn known file = snd (knownAt known file)
    knownAt known file = case Map.lookup file.path known of
      Just info -> info
      Nothing   ->
        error $ "mkEstimatedTaskMap: no info for input " <> show file.path
    producedPaths = Set.unions $ map taskOutputPaths $ Map.keys taskMap
    diskInputs = Set.filter (\i -> Set.notMember i.path producedPaths) $
      Set.unions [ (taskShape t).inputFiles | t <- Map.keys taskMap ]
    withDiskSize i = do
      let VirtualFilePath path = i.path
      fmap (\size -> (i.path, withSize (EstimatedByTask size) i)) <$>
        taskFileSize path

-- | Evaluate the shapes of the given tasks (their input and output files,
-- stat keys and output models), in chunks sparked in parallel, and wait for
-- them: with several capabilities (@+RTS -N@) the shapes, which every pass of
-- 'validateTaskMap' and the estimates read, are made on all cores at once
-- (bootstrap-compute #1579: 70% of an O(2) nmax-10 map's validation time).
-- A 'WrappedTask' keeps its shape, so nothing is computed twice; the shapes
-- are the ones the passes would make, so the result is the same. This thread
-- works from the last chunk back, as idle capabilities take the first ones.
sparkShapes :: IsTask a => [a] -> ()
sparkShapes tasks = foldr par () chunks `seq` foldl' (flip seq) () (reverse chunks)
  where
    chunks = map (foldl' (\() t -> forceShape (taskShape t)) ()) (chunksOf 512 tasks)
    forceShape s = Set.size s.inputFiles `seq` Set.size s.outputFiles `seq`
      rnf s.statKey `seq` Map.size s.outputModels `seq` ()
    chunksOf n xs = case splitAt n xs of
      ([], _)    -> []
      (c, rest) -> c : chunksOf n rest

-- | Evaluate the estimations of the given estimated tasks (their input and
-- output files with their sizes, memory, the runtime estimate's constructor,
-- and the encoded summaries), as 'sparkShapes' does for the shapes. The
-- estimates are lazy, and before this the master's first reader made them, on
-- one capability: at O(2) nmax 14,
-- 'Hyperion.Scheduler.RunTasks.Report.reportBeforeRun' spent ~100 s (of 125 s
-- in production, after the map's capabilities were given back) making them
-- (bootstrap-compute #1579). An estimate is the same value whoever makes it.
--
-- The tasks come in levels (see 'mkEstimatedTaskMap'): a task's estimation
-- reads its input sizes, which are the estimations of tasks in lower levels.
-- A level's chunks are sparked and waited for before the next level's, so no
-- chunk waits on another still being made. Chunks are small (64 tasks), so
-- that small levels (a few thousand tasks at O(2) nmax 14) are shared by all
-- capabilities too.
sparkEstimations :: [[EstimatedTask a]] -> ()
sparkEstimations = foldl' (\() level -> sparkLevel level) ()
  where
    sparkLevel level = let chunks = map forceChunk (chunksOf 64 level)
      in foldr par () chunks `seq` foldl' (flip seq) () (reverse chunks)
    forceChunk = foldl' (\() t -> forceEstimation (taskEstimation t)) ()
    forceEstimation e = forceFiles e.inputs `seq` forceFiles e.outputs `seq`
      modelEstimate e.estimates.memory `seq` schedulingEstimate e.estimates.memory `seq`
      forceConstructor e.estimates.runtime `seq` rnf e.inputSummary `seq` rnf e.producerSummary
    forceFiles = Set.foldl' (\() f -> modelEstimate f.fileSize `seq` schedulingEstimate f.fileSize `seq` ()) ()
    forceConstructor x = x `seq` ()
    chunksOf n xs = case splitAt n xs of
      ([], _)    -> []
      (c, rest) -> c : chunksOf n rest
