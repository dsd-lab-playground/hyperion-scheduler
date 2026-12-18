{-# LANGUAGE AllowAmbiguousTypes   #-}
{-# LANGUAGE BangPatterns          #-}
{-# LANGUAGE DataKinds             #-}
{-# LANGUAGE DefaultSignatures     #-}
{-# LANGUAGE DeriveAnyClass        #-}
{-# LANGUAGE DerivingStrategies    #-}
{-# LANGUAGE DerivingVia           #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE LambdaCase            #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE OverloadedStrings     #-}
{-# LANGUAGE RankNTypes            #-}
{-# LANGUAGE StaticPointers        #-}
{-# LANGUAGE TypeFamilies          #-}

module Hyperion.Scheduler.Stats
  ( TaskAndFileStats (..)
  , TaskRecord (..)
  , RecordTask (..)
  , ScheduledEstimates (..)
  , TaskStats (..)
  , TaskResourceMap
  , FileStats (..)
  , Trials (..)
  , toTrials
  , Accuracy (..)
  , taskEstimatesAt
  , accuracyBy
  , fileSizeAccuracyBy
  , modelAccuracyOf
  , modelFileSizeAccuracyOf
  , recordToStats
  , outputFileSizes
  , approxRuntime
  , maxMemory
  , memoryCorrection
  , runtimeCorrection
  , fileSizeCorrection
  , lookupTaskStats
  , lookupFileStats
  , readTaskStats
  , readTaskRecords
  , writeTaskRecords
  , resolversFileFor
  , compactTaskRecordsFile
  , writeTaskStats
  , StatsFiles (..)
  , noStats
  , readStatsFiles
  , listStatFiles
  , uniqueStatFiles
  , RunStatsFiles (..)
  , timestampedRunStatsFiles
  , writeRunStats
  , mergeStatFiles
  ) where

import Control.DeepSeq                (NFData, deepseq)
import Control.Monad                  ((<=<))
import Control.Monad.Catch            (Handler (..), catches)
import Control.Monad.IO.Class         (MonadIO, liftIO)
import Data.Aeson                     (AesonException, FromJSON, ToJSON)
import Data.Aeson                     qualified as Aeson
import Data.Aeson.KeyMap              qualified as KeyMap
import Data.Aeson.Types               qualified as Aeson
import Data.Binary                    (Binary)
import Data.Binary                    qualified as Binary
import Data.BinaryHash                (hashBase64SafeByteString)
import Data.ByteString                (ByteString)
import Data.ByteString                qualified as B
import Data.Containers.ListUtils      (nubOrd)
import Data.Foldable                  (fold)
import Data.List                      (foldl', sort, stripPrefix)
import Data.List.Extra                (maximumOn, minimumOn)
import Data.List.NonEmpty             (NonEmpty (..), nonEmpty)
import Data.List.NonEmpty             qualified as NonEmpty
import Data.Map.Monoidal              (MonoidalMap (..))
import Data.Map.Strict                (Map)
import Data.Map.Strict                qualified as Map
import Data.Maybe                     (fromMaybe, mapMaybe)
import Data.Set                       (Set)
import Data.Set                       qualified as Set
import Data.Text                      (Text)
import Data.Text.Encoding             qualified as Text
import Data.Time                      (UTCTime)
import Data.Time.Clock                (NominalDiffTime)
import Data.Time.Format               (defaultTimeLocale, formatTime)
import Data.Typeable                  (typeOf, typeRepFingerprint)
import GHC.Generics                   (Generic, Generically (..))
import Hyperion.Log                   qualified as Log
import Hyperion.OsPath                (OsPath, takeDirectory, takeFileName,
                                       (<.>), (</>))
import Hyperion.OsString              (fromString, toString)
import Hyperion.Scheduler.FilePath    (VirtualFilePath)
import Hyperion.Scheduler.StatKey     (EncodedSummary, FileStatKey,
                                       IsFileStatKey (..), IsStatKey (..),
                                       SizedTaskFile (..), StatKey,
                                       decodeFileStatKey, decodeStatKey,
                                       decodeSummary, unitSummary)
import Hyperion.Scheduler.Task.IsTask (ResourceEstimates (..),
                                       TaskEstimation (..))
import Hyperion.Scheduler.Task.WrappedTask (WrappedTask (..))
import Hyperion.Scheduler.Types       (Estimate, FileSize (..), MemorySize (..),
                                       Node, NumCPUs)
import Hyperion.Util.EncodeFile       (encodeJsonFileAtomic)
import Hyperion.Util.ToPath           (hashBasePath)
import Prelude                        hiding (readFile, (^))
import Prelude qualified
import System.Directory.OsPath        (canonicalizePath, doesDirectoryExist,
                                       doesFileExist, listDirectory)
import System.File.OsPath             (readFile)

(^) :: Num a => a -> Int -> a
(^) = (Prelude.^)

-- | A record of task and information about when and how it ran
data TaskRecord a = MkTaskRecord
  { task                :: a
  , taskStart           :: UTCTime
  , taskRuntime         :: NominalDiffTime
  , taskMemory          :: Maybe MemorySize
  , taskNode            :: Node
  , taskNumCPUs         :: NumCPUs
  , taskFileSizes       :: Map FileStatKey (NonEmpty FileSize)
  , taskEstimates       :: ScheduledEstimates
  , taskStatKey         :: Maybe StatKey
    -- ^ Recorded rather than recomputed from 'task': a stat key is a reduced
    -- projection of the task, and the projection needs a typed key and its
    -- config, neither of which survives serialization. Without it a record read
    -- back from a file could not be grouped with its comparable siblings.
  , taskInputSummary    :: Maybe EncodedSummary
    -- ^ The input summary, from the sizes of the input files when the task
    -- ran. 'Nothing' if the task has no stat key.
  , taskProducerSummary :: Maybe EncodedSummary
    -- ^ The producer summary, from the sizes of the input files when the task
    -- ran: what the sizes of the output files are estimated from. 'Nothing'
    -- if no output file has a file stat key.
  } deriving (Eq, Ord, Show, Generic, ToJSON, FromJSON, Functor)

-- | What the scheduler predicted for a task, recorded next to what the task
-- actually used, so the predictions can be judged after the run.
--
-- Estimates are deliberately kept out of 'TaskStats': that file is read back as
-- the input to scheduling, so a prediction stored there could later be consumed
-- as though it had been observed. A task record is only ever written.
data ScheduledEstimates = MkScheduledEstimates
  { memory    :: Estimate MemorySize
  , runtime   :: Estimate NominalDiffTime
    -- ^ At the 'NumCPUs' the task was given, so it pairs with 'taskRuntime'.
  , fileSizes :: Map FileStatKey (Estimate FileSize)
    -- ^ Keyed as 'taskFileSizes' is, so predicted and actual sizes line up key
    -- by key. Output files only, because those are the ones a run measures; an
    -- input's predicted size belongs to the record of the task that produced
    -- it.
  } deriving (Eq, Ord, Show, Generic, ToJSON, FromJSON)

-- | The estimates a task was scheduled on, as of the given CPU allocation,
-- from its final estimation. The runtime is evaluated from the very curve the
-- scheduler used, so the two cannot disagree.
taskEstimatesAt :: NumCPUs -> TaskEstimation -> ScheduledEstimates
taskEstimatesAt numCpus estimation = MkScheduledEstimates
  { memory    = estimation.estimates.memory
  , runtime   = fmap ($ numCpus) estimation.estimates.runtime
  -- Files sharing a stat key are estimated alike, so the duplicates this
  -- discards are equal anyway.
  , fileSizes = Map.fromListWith max
      [ (statKey, info.fileSize)
      | info <- Set.toList estimation.outputs
      , Just statKey <- [info.fileStatKey]
      ]
  }

-- | Measured resource usage over what was predicted for it, so a ratio above
-- one means the run used more than predicted -- the dangerous direction for
-- memory. 'Nothing' where nothing could be scored: no memory figure was
-- measured, or the prediction was zero and no ratio exists.
data Accuracy = MkAccuracy
  { memory  :: Maybe (Trials Double)
  , runtime :: Maybe (Trials Double)
  }
  deriving (Eq, Ord, Show, Generic, ToJSON, FromJSON)
  deriving (Semigroup, Monoid) via (Generically Accuracy)

-- | 'accuracyBy' for file sizes, which need no grouping function: a file stat
-- key is what they are grouped by. A size is scored where it was both predicted
-- and measured, so a file whose size could not be measured is left out.
fileSizeAccuracyBy
  :: (forall x . Estimate x -> x)
  -> [TaskRecord a]
  -> Map FileStatKey (Trials Double)
fileSizeAccuracyBy predicted records = getMonoidalMap $ foldMap one records
  where
    one record = MonoidalMap $ Map.mapMaybe id $ Map.intersectionWith score
      record.taskFileSizes record.taskEstimates.fileSizes
    score measured estimate = case realToFrac (predicted estimate) of
      prediction
        | prediction <= 0 -> Nothing
        | otherwise ->
            Just $ toTrials $ NonEmpty.map (ratio prediction) measured
    ratio prediction size = fromIntegral size / prediction

-- | Scores records against one of their two estimates, grouped by whatever
-- identifies them; records the grouping function rejects are left out. With
-- 'Hyperion.Scheduler.Types.schedulingEstimate' it scores the scheduling
-- decisions, with 'Hyperion.Scheduler.Types.modelEstimate' the tasks' own
-- models. Group by @(.taskStatKey)@ for precision, or by a task's tag for a
-- summary a person can read.
accuracyBy
  :: Ord k
  => (TaskRecord a -> Maybe k)
  -> (forall x . Estimate x -> x)
  -> [TaskRecord a]
  -> Map k Accuracy
accuracyBy groupKey predicted = accuracyWith groupKey $ \record ->
  let estimates = record.taskEstimates
  in Just (predicted estimates.memory, predicted estimates.runtime)

-- | 'accuracyBy' with the memory and runtime predictions given per record.
-- Records with no prediction are left out.
accuracyWith
  :: Ord k
  => (TaskRecord a -> Maybe k)
  -> (TaskRecord a -> Maybe (MemorySize, NominalDiffTime))
  -> [TaskRecord a]
  -> Map k Accuracy
accuracyWith groupKey predict records = getMonoidalMap $ foldMap one records
  where
    one record = case (,) <$> groupKey record <*> predict record of
      Nothing -> mempty
      Just (key, (memory, runtime)) -> MonoidalMap $ Map.singleton key
        MkAccuracy
          { memory = do
              measured <- record.taskMemory
              ratio (realToFrac measured) (realToFrac memory)
          , runtime = ratio (realToFrac record.taskRuntime) (realToFrac runtime)
          }
    ratio measured prediction
      | prediction <= 0 = Nothing
      | otherwise       = Just $ singleTrial (measured / prediction)

-- | Model accuracy for the current model of the stat key type @k@, evaluated
-- at each record's stat key and input summary, rather than for the model the
-- run had. It judges a changed model against recorded runs. Records of other
-- key types, or whose summary does not decode, are left out.
modelAccuracyOf
  :: forall k a . IsStatKey k => [TaskRecord a] -> Map StatKey Accuracy
modelAccuracyOf = accuracyWith (.taskStatKey) $ \record -> do
  key <- decodeStatKey @k =<< record.taskStatKey
  summary <- decodeSummary =<< record.taskInputSummary
  pure
    ( memoryEstimate key summary
    , runtimeEstimate key summary record.taskNumCPUs
    )

-- | 'modelAccuracyOf' for file sizes, evaluated at each record's file stat
-- keys and producer input summary.
modelFileSizeAccuracyOf
  :: forall k a . (IsFileStatKey k, FromJSON k)
  => [TaskRecord a] -> Map FileStatKey (Trials Double)
modelFileSizeAccuracyOf records = getMonoidalMap $ foldMap one records
  where
    one record = MonoidalMap $ Map.fromList
      [ (fileStatKey, toTrials (NonEmpty.map (ratio prediction) sizes))
      | Just summary <- [decodeSummary =<< record.taskProducerSummary]
      , (fileStatKey, sizes) <- Map.toList record.taskFileSizes
      , Just key <- [decodeFileStatKey @k fileStatKey]
      , let prediction = realToFrac (fileSizeEstimate key summary) :: Double
      , prediction > 0
      ]
    ratio prediction size = fromIntegral size / prediction

-- | Observations of one quantity, merged without keeping them.
--
-- 'mean' and 'variance' are 'Double': a variance in bytes squared overflows an
-- 'Int' at 3 GB. 'min' and 'max' are only compared, so they keep the measured
-- type and stay exact.
data Trials a = MkTrials
  { mean      :: Double
  , min       :: a
  , max       :: a
  , variance  :: Double -- ^ biased variance, i.e. <x^2> - <x>^2
  , numTrials :: Int
  } deriving (Eq, Ord, Show, Generic, ToJSON, FromJSON, NFData)

singleTrial :: Real a => a -> Trials a
singleTrial x = MkTrials (realToFrac x) x x 0 1

toTrials :: Real a => NonEmpty a -> Trials a
toTrials (x :| xs) = foldr (<>) (singleTrial x) $ map singleTrial xs

-- | Merging needs nothing of the measured type but 'Ord': the statistics that
-- require arithmetic are held as 'Double'.
instance Ord a => Semigroup (Trials a) where
  t1 <> t2 = MkTrials
    { mean      = (t1.mean*n1 + t2.mean*n2)/n12
    , min       = min t1.min t2.min
    , max       = max t1.max t2.max
    , variance  = (t1.mean-t2.mean)^2*n1*n2/(n12^2)
                  + (n1*t1.variance + n2*t2.variance)/n12
    , numTrials = t1.numTrials + t2.numTrials
    }
    where
      n1 = fromIntegral t1.numTrials
      n2 = fromIntegral t2.numTrials
      n12 = n1 + n2

data TaskResources a = MkTaskResources
  { runtime :: a
  , memory  :: a
  }
  deriving (Eq, Ord, Show, Generic, FromJSON, ToJSON, NFData, Functor)
  deriving (Semigroup, Monoid) via (Generically (TaskResources a))

newtype TaskResourceMap = MkTaskResourceMap (Map NumCPUs (TaskResources (Maybe (Trials Double))))
  deriving stock (Eq, Ord, Show)
  deriving newtype (FromJSON, ToJSON, NFData)
  deriving (Semigroup, Monoid) via (MonoidalMap NumCPUs (TaskResources (Maybe (Trials Double))))

taskResourceMapSingleton :: TaskRecord a -> TaskResourceMap
taskResourceMapSingleton record = MkTaskResourceMap $
  Map.singleton record.taskNumCPUs $ MkTaskResources
  { runtime = Just $ singleTrial (realToFrac record.taskRuntime)
  , memory  = fmap (singleTrial . realToFrac) record.taskMemory
  }

nonEmptyMemoryEntries :: TaskResourceMap -> Maybe (NonEmpty (NumCPUs, Trials Double))
nonEmptyMemoryEntries (MkTaskResourceMap m) = nonEmpty $ mapMaybe getMemory (Map.toList m)
  where
    getMemory (n, r) = case r.memory of
      Just mem -> Just (n, mem)
      Nothing  -> Nothing

nonEmptyRuntimeEntries :: TaskResourceMap -> Maybe (NonEmpty (NumCPUs, Trials Double))
nonEmptyRuntimeEntries (MkTaskResourceMap m) = nonEmpty $ mapMaybe getRuntime (Map.toList m)
  where
    -- Samples at zero CPUs are no longer recorded, but a stat file written
    -- before that may hold some, and one is enough to make 'fitSpeedup' divide
    -- by zero. A task whose only samples are there keeps its own model.
    getRuntime (n, r) = case r.runtime of
      Just t | n > 0 -> Just (n, t)
      _              -> Nothing

maxMemory :: TaskResourceMap -> Maybe MemorySize
maxMemory = fmap (round . maximum . fmap ((.max) . snd)) . nonEmptyMemoryEntries

-- | Approximates speedup (defined as the un-normalized inverse time)
-- as a function of 'n', given the sample data. If n is to the left of
-- all of the sample points, we do a linear interpolation through the
-- origin and the leftmost point. If n is to the right of all the
-- sample points, we use Amdahl's law with some pre-specified p \in
-- [0,1]. Otherwise, we do linear interpolation in the interval where
-- n lives.
--
-- Edit: Actually, turning off Amdahl's law for now, since it seems to
-- lead to worse builds (expensive block_3d computations get WAY too
-- many cores).
-- p = 0.971371 -- Amdahl's law for blocks_3d
fitSpeedup :: Maybe Double -> NonEmpty (NumCPUs, Double) -> NumCPUs -> Double
fitSpeedup maybeAmdahlP speedups' = speedup
  where
    speedups = NonEmpty.toList speedups'

    (minN, minS) = minimumOn fst speedups
    (maxN, maxS) = maximumOn fst speedups

    speedup n
      | n <= minN = minS * (fromIntegral n / fromIntegral minN)
      | n >= maxN =
          case maybeAmdahlP of
            Just p -> amdahlFit p (maxN, maxS) n
            Nothing ->
              -- TODO: Currently this does a linear fit through the origin
              -- and the maximum point. Wouldn't it be better to do a
              -- linear interpolation through the first data point and the
              -- last point?
              maxS * (fromIntegral n / fromIntegral maxN)
      -- In this case, there must be at least two data points, with n
      -- lying between them
      | otherwise = go speedups
      where
        go ((n1,s1) : (n2,s2) : ss)
          | n >= n1 && n <= n2 =
            (fromIntegral (n-n1)*s2 + fromIntegral (n2-n)*s1) / fromIntegral (n2 - n1)
          | otherwise = go ((n2,s2) : ss)
        go _ = error $ concat
          [ "Couldn't find a pair of data points that n lies between"
          , "\nspeedups: ", show speedups
          , "\nn: ", show n
          ]

-- | Given a data point (n0,s0), where n0 = numThreads, and s0 is the
-- speedup (inverse time), and the proportion p in amdahl's law, find
-- the predicted speedup with n threads.
amdahlFit :: Double -> (NumCPUs, Double) -> NumCPUs -> Double
amdahlFit p (n0, s0) n = (1 - p + p/fromIntegral n0) / (1 - p + p/fromIntegral n) * s0

-- | Here, p is the parameter in Amdahl's law.
fitRuntime
  :: Maybe Double
  -> NonEmpty (NumCPUs, Trials Double)
  -> NumCPUs
  -> NominalDiffTime
fitRuntime p points = runtime
  where
    speedups = fmap (\(n,r) -> (n, 1 / r.mean)) points
    speedup = fitSpeedup p speedups
    runtime n = realToFrac (1 / speedup n)

-- | Here, p is the parameter in Amdahl's law, used when the number of
-- threads is larger than any given data points.
approxRuntime :: Maybe Double -> TaskResourceMap -> Maybe (NumCPUs -> NominalDiffTime)
approxRuntime p = fmap (fitRuntime p) . nonEmptyRuntimeEntries

-- | The correction of a memory model by statistics recorded with other input
-- summaries: the largest ratio of the measured memory to the model's
-- prediction for the same inputs. 'Nothing' without such a ratio.
memoryCorrection :: [(MemorySize, TaskResourceMap)] -> Maybe Double
memoryCorrection observations = largestRatio
  [ (fromIntegral measured, fromIntegral model)
  | (model, resources) <- observations
  , Just measured <- [maxMemory resources]
  ]

-- | 'memoryCorrection' for runtime. At each CPU count, the corrected runtime
-- is the given model's times the mean ratio of the measured runtime to the
-- model's prediction for the same inputs; these are then fitted over CPU
-- counts like measured runtimes. Returns the mean ratio and the curve.
runtimeCorrection
  :: (NumCPUs -> NominalDiffTime)
  -> [(NumCPUs -> NominalDiffTime, TaskResourceMap)]
  -> Maybe (Double, NumCPUs -> NominalDiffTime)
runtimeCorrection currentModel observations = do
  ratios <- nonEmpty $ Map.toList $ Map.map mean $ Map.fromListWith (<>)
    [ (n, [trials.mean / realToFrac (model n)])
    | (model, resources) <- observations
    , Just entries <- [nonEmptyRuntimeEntries resources]
    , (n, trials) <- NonEmpty.toList entries
    , model n > 0
    ]
  speedups <- nonEmpty
    [ (n, 1 / corrected)
    | (n, ratio) <- NonEmpty.toList ratios
    , let corrected = realToFrac (currentModel n) * ratio
    , corrected > 0
    ]
  let speedup = fitSpeedup Nothing speedups
  pure
    ( mean (map snd (NonEmpty.toList ratios))
    , \n -> realToFrac (1 / speedup n)
    )
  where
    mean xs = sum xs / fromIntegral (length xs)

-- | 'memoryCorrection' for a file size: the largest ratio of a recorded size
-- to the model's prediction for the same producer inputs.
fileSizeCorrection :: [(FileSize, Trials FileSize)] -> Maybe Double
fileSizeCorrection observations = largestRatio
  [ (fromIntegral trials.max, fromIntegral model)
  | (model, trials) <- observations
  ]

-- | The largest ratio of a measurement to a positive prediction, if any.
largestRatio :: [(Double, Double)] -> Maybe Double
largestRatio pairs = fmap maximum $ nonEmpty
  [ measured / predicted | (measured, predicted) <- pairs, predicted > 0 ]

-- | The resource usage of tasks, by stat key and input summary.
newtype TaskStats =
  MkTaskStats (Map StatKey (Map EncodedSummary TaskResourceMap))
  deriving stock (Eq, Ord, Show)
  deriving newtype (FromJSON, ToJSON, NFData)
  deriving (Semigroup, Monoid)
    via (MonoidalMap StatKey (MonoidalMap EncodedSummary TaskResourceMap))


-- | Needs nothing of the task itself beyond what the record already states, so
-- it applies to records read back from a file as well as to freshly written
-- ones -- statistics can be rebuilt offline.
recordToStats :: TaskRecord a -> TaskAndFileStats
recordToStats record = MkTaskAndFileStats taskStats fileStats where
  -- A task with no stat key contributes no resource statistics: it performed
  -- no computation, so the only thing its runtime would measure is scheduler
  -- bookkeeping. Its file sizes (if any) are still recorded below.
  --
  -- The same goes for a task that ran on no CPUs, which is how a task that does
  -- not run remotely appears here. Beyond measuring nothing, such an
  -- observation cannot be fitted: 'fitSpeedup' interpolates towards the origin,
  -- so a sample at zero CPUs divides by zero and yields a curve of NaN and
  -- infinity for every CPU count.
  taskStats = MkTaskStats $ case record.taskStatKey of
    Just statKey | record.taskNumCPUs > 0 ->
      Map.singleton statKey $ Map.singleton
        (summaryOf record.taskInputSummary) (taskResourceMapSingleton record)
    _ -> Map.empty
  fileStats = MkFileStats $ Map.map
    (Map.singleton (summaryOf record.taskProducerSummary) . toTrials)
    record.taskFileSizes
  -- Records from tasks whose files have no stat key have no summary either.
  summaryOf = fromMaybe unitSummary

-- | The measured sizes of a task's output files, by file stat key, as a
-- 'TaskRecord' holds them. Outputs only: their sizes are recorded with the
-- producer summary. Files with no file stat key are not recorded.
outputFileSizes
  :: Set SizedTaskFile
  -> Map VirtualFilePath FileSize
  -> Map FileStatKey (NonEmpty FileSize)
outputFileSizes outputs sizes = Map.fromListWith (<>)
  [ (statKey, NonEmpty.singleton size)
  | info <- Set.toList outputs
  , Just statKey <- [info.fileStatKey]
  , Just size <- [Map.lookup info.path sizes]
  ]

-- | Sizes are exact: 'Trials' keeps its extremes in the measured type, so a
-- byte count never passes through a 'Double'.
newtype FileStats =
  MkFileStats (Map FileStatKey (Map EncodedSummary (Trials FileSize)))
  deriving stock (Eq, Ord, Show)
  deriving newtype (FromJSON, ToJSON, NFData)
  deriving (Semigroup, Monoid)
    via (MonoidalMap FileStatKey (MonoidalMap EncodedSummary (Trials FileSize)))

data TaskAndFileStats = MkTaskAndFileStats TaskStats FileStats
  deriving (Eq, Ord, Show, Generic, FromJSON, ToJSON, NFData)
  deriving (Semigroup, Monoid) via Generically TaskAndFileStats

-- | The recorded sizes of files with the given stat key, by the producer
-- input summary.
lookupFileStats
  :: FileStatKey -> TaskAndFileStats -> Map EncodedSummary (Trials FileSize)
lookupFileStats key (MkTaskAndFileStats _ (MkFileStats fileSizes)) =
  Map.findWithDefault Map.empty key fileSizes

-- | The recorded resource usage of tasks with the given stat key, by input
-- summary. A key that differs (for instance because an estimate-relevant
-- config field changed) has none.
lookupTaskStats
  :: StatKey -> TaskAndFileStats -> Map EncodedSummary TaskResourceMap
lookupTaskStats statKey (MkTaskAndFileStats (MkTaskStats statsMap) _) =
  Map.findWithDefault Map.empty statKey statsMap

-- TODO: rename to writeTaskAndFileStats?
writeTaskStats :: MonadIO m => OsPath -> TaskAndFileStats -> m ()
writeTaskStats statFile stats = do
  Log.info "Writing TaskStats to file" statFile
  encodeJsonFileAtomic statFile stats

-- | Throws AesonException on parsing error.
throwDecodeFileStrict :: FromJSON a => OsPath -> IO a
throwDecodeFileStrict file = do
  bytes <- readFile file
  Aeson.throwDecodeStrict $ B.toStrict bytes

-- | Version of Aeson.eitherDecodeFileStrict
-- that also catches IOError
eitherReadFileStrict :: FromJSON a => OsPath -> IO (Either String a)
eitherReadFileStrict file = do
  (Right <$> throwDecodeFileStrict file)
    `catches`
    [ Handler (pure . Left . show @IOError)
    , Handler (pure . Left . show @AesonException)
    ]

-- | Read back records written by 'writeTaskRecords' (or, before
-- bootstrap-compute #1672, records files without a resolvers file beside
-- them), skipping (with a warning) any file that does not parse.
--
-- Read them as @'TaskRecord' 'Aeson.Value'@ unless the task type is known and
-- has a 'FromJSON' instance: a
-- 'Hyperion.Scheduler.Task.WrappedTask.WrappedTask' cannot have one, so the
-- task itself usually stays uninterpreted. Everything
-- an estimate can be judged by -- the stat key, the estimates, the
-- measurements -- comes back typed regardless. Each task's resolver comes back
-- in full, as it was before it was written once (see 'writeTaskRecords').
readTaskRecords :: (MonadIO m, FromJSON a) => [OsPath] -> m [TaskRecord a]
readTaskRecords files = concat <$> mapM readOne files
  where
    readOne file = do
      records <- liftIO $ eitherReadTaskRecords file
      case records of
        Left e -> do
          Log.warn "Couldn't parse task records file" (file, e)
          pure []
        Right r -> pure r

-- | One records file. With a resolvers file beside it (see
-- 'resolversFileFor'), each task's @resolver@ that is a reference (a JSON
-- string, which is what 'writeTaskRecords' makes of every resolver) is
-- replaced by what it refers to; without one, the records are read as they
-- are.
eitherReadTaskRecords :: FromJSON a => OsPath -> IO (Either String [TaskRecord a])
eitherReadTaskRecords file = do
  let resolversFile = resolversFileFor file
  shared <- doesFileExist resolversFile
  if not shared
    then eitherReadFileStrict file
    else do
      resolvers <- eitherReadFileStrict resolversFile
      values <- eitherReadFileStrict file
      pure $ do
        table <- resolvers
        vs <- values
        traverse (Aeson.parseEither Aeson.parseJSON <=< expandResolver table) vs

-- | The file that holds the resolvers of a records file's tasks once (see
-- 'writeTaskRecords'): @task_resolvers_<rest>@ beside @task_records_<rest>@,
-- or @resolvers_<name>@ beside a file with another name. Never a name that
-- starts with @task_records@, so a glob for the records files does not
-- match it.
resolversFileFor :: OsPath -> OsPath
resolversFileFor recordsFile = takeDirectory recordsFile </> fromString name
  where
    recordsName = toString (takeFileName recordsFile)
    name = case stripPrefix "task_records" recordsName of
      Just rest -> "task_resolvers" <> rest
      Nothing   -> "resolvers_" <> recordsName

-- | Write task records to the given file as a JSON list, one object per
-- record, with each task's @resolver@ (a field of every
-- 'Hyperion.Scheduler.Task.Task.Task') replaced by a hash of its JSON, and
-- each distinct resolver written once, keyed by that hash, to
-- 'resolversFileFor' the file. Records keep every other field as they were,
-- so a reader that does not look at the resolver reads them as before;
-- 'readTaskRecords' puts the resolvers back. bootstrap-compute #1672: one
-- resolver (the sampled block store's ~54 KB table) was repeated in each of
-- 6,118 records, 96% of a 328 MB file. A task without a @resolver@ field is
-- written as it is.
--
-- The resolvers are found in a first pass that keeps only their hashes and
-- one copy of each, so the records are never all held as JSON at once.
--
-- A task whose 'resolverKey' was seen before is not encoded in the first pass:
-- its resolver's hash is the one found then (bootstrap-compute #1697: at O(2)
-- nmax 14, encoding and hashing one 174 KB resolver for each of 61,065 tasks
-- took 3 min 53 s, with the job's nodes idle). The files are the same.
writeTaskRecords :: (MonadIO m, RecordTask a) => OsPath -> [TaskRecord a] -> m ()
writeTaskRecords file records = do
  encodeJsonFileAtomic (resolversFileFor file) table
  encodeJsonFileAtomic file $
    zipWith (\ref record -> withResolverRef ref (Aeson.toJSON record)) refs records
  where
    (table, refs) = shareResolvers (map (.task) records)

-- | A task that 'writeTaskRecords' can write.
class ToJSON a => RecordTask a where
  -- | A cheap stand-in for the task's resolver: two tasks with the same key
  -- have resolvers with the same JSON. 'Nothing' if not known; such a task's
  -- resolver is found from its JSON.
  resolverKey :: a -> Maybe ByteString
  resolverKey _ = Nothing

instance RecordTask Aeson.Value

-- | The task's type and its 'WrappedTask' resolver hash, a hash of the
-- resolver's 'Binary' encoding: within a type, the same encoding is the same
-- resolver, and so the same JSON.
instance RecordTask WrappedTask where
  resolverKey (MkWrappedTask { task = t, resolverHash = rh }) =
    (B.toStrict (Binary.encode (typeRepFingerprint (typeOf t))) <>) <$> rh

-- | Rewrite a records file written before bootstrap-compute #1672 in place,
-- with each distinct resolver once in a file beside it (see
-- 'writeTaskRecords'), and say whether it did. A file that has a resolvers
-- file already is left as it is. Throws if the file cannot be read, and then
-- writes nothing. The resolvers file is written first, and 'readTaskRecords'
-- reads full resolvers next to it as they are, so the file reads the same at
-- every step.
compactTaskRecordsFile :: MonadIO m => OsPath -> m Bool
compactTaskRecordsFile file = liftIO $ do
  compacted <- doesFileExist (resolversFileFor file)
  if compacted
    then pure False
    else eitherReadTaskRecords @Aeson.Value file >>= \case
      Left e -> ioError $ userError $
        "compactTaskRecordsFile: cannot read " <> show file <> ": " <> e
      Right records -> True <$ writeTaskRecords file records

-- | The distinct resolvers of the given tasks (as JSON), by hash, and each
-- task's hash ('Nothing' for a task without a resolver).
--
-- A task whose 'resolverKey' was seen before gets the reference found then,
-- without being encoded.
shareResolvers :: RecordTask a => [a] -> (Map Text Aeson.Value, [Maybe Text])
shareResolvers tasks = (table, reverse refs)
  where
    (table, refs, _) = foldl' step (Map.empty, [], Map.empty) tasks
    step (!m, acc, !seen) t = case resolverKey t of
      Just k | Just ref <- Map.lookup k seen -> (m, ref : acc, seen)
      key ->
        let (m', ref) = case resolverOf (Aeson.toJSON t) of
              Nothing -> (m, Nothing)
              Just r  ->
                let h = resolverHash r
                in h `seq` (Map.insertWith (\_new old -> old) h r m, Just h)
        in m' `seq` (m', ref : acc, maybe seen (\k -> Map.insert k ref seen) key)
    resolverOf (Aeson.Object o) = KeyMap.lookup "resolver" o
    resolverOf _                = Nothing

-- | A resolver's reference: the hash of its JSON encoding.
resolverHash :: Aeson.Value -> Text
resolverHash = Text.decodeUtf8 . hashBase64SafeByteString . Aeson.encode

-- | A record (as JSON) with its task's resolver replaced by the given
-- reference.
withResolverRef :: Maybe Text -> Aeson.Value -> Aeson.Value
withResolverRef Nothing v = v
withResolverRef (Just ref) v = overTask (KeyMap.insert "resolver" (Aeson.String ref)) v

-- | The inverse of 'withResolverRef': a record (as JSON) whose task's resolver
-- is a reference, with the resolver it refers to.
expandResolver :: Map Text Aeson.Value -> Aeson.Value -> Either String Aeson.Value
expandResolver table v@(Aeson.Object record) =
  case KeyMap.lookup "task" record of
    Just (Aeson.Object task) -> case KeyMap.lookup "resolver" task of
      Nothing -> Right v
      Just (Aeson.String ref) -> case Map.lookup ref table of
        Just resolver -> Right (overTask (KeyMap.insert "resolver" resolver) v)
        Nothing -> Left ("no resolver " <> show ref <> " in the resolvers file")
      -- A resolver in full: the records file was written before its
      -- resolvers file (see 'compactTaskRecordsFile').
      Just _ -> Right v
    _ -> Right v
expandResolver _ v = Right v

-- | Change a record's task (as JSON), if it is an object.
overTask :: (Aeson.Object -> Aeson.Object) -> Aeson.Value -> Aeson.Value
overTask f (Aeson.Object record) = Aeson.Object $
  maybe record (\task -> KeyMap.insert "task" (g task) record) (KeyMap.lookup "task" record)
  where
    g (Aeson.Object task) = Aeson.Object (f task)
    g other               = other
overTask _ v = v

-- TODO: rename to readTaskAndFileStats?
readTaskStats :: MonadIO m => [OsPath] -> m TaskAndFileStats
readTaskStats statFiles = do
  stats <- go statFiles mempty
  warnOnSingletonGroups stats
  pure stats
  where
    go [] acc = pure acc
    go (file : files) acc = do
      newStats_either <- liftIO $ eitherReadFileStrict file
      newStats <- case newStats_either of
        Left e  -> Log.warn "Couldn't parse stats file" (file, e) >> pure mempty
        Right s -> pure s
      newStats `deepseq` go files (acc <> newStats)

-- | Task statistics, and the stat files that hold them. Passing this from one
-- run to the next uses each run's statistics without reading files again.
data StatsFiles = MkStatsFiles
  { stats :: TaskAndFileStats
  , files :: [OsPath]
  }

-- | No statistics.
noStats :: StatsFiles
noStats = MkStatsFiles { stats = mempty, files = [] }

-- | The given paths made canonical (absolute, with no @.@, @..@ or symbolic
-- links), without duplicates, so that no file is read twice.
uniqueStatFiles :: MonadIO m => [OsPath] -> m [OsPath]
uniqueStatFiles = liftIO . fmap nubOrd . traverse canonicalizePath

-- | Read the given stat files, each once (see 'uniqueStatFiles').
readStatsFiles :: MonadIO m => [OsPath] -> m StatsFiles
readStatsFiles paths = do
  files <- uniqueStatFiles paths
  Log.info "Reading task stats" files
  stats <- readTaskStats files
  pure MkStatsFiles { stats = stats, files = files }

-- | The given paths, with each directory replaced by the files in it whose
-- names satisfy the predicate, in name order, without duplicates (see
-- 'uniqueStatFiles').
listStatFiles :: (OsPath -> Bool) -> [OsPath] -> IO [OsPath]
listStatFiles isStatFile paths = uniqueStatFiles . concat =<< traverse expand paths
  where
    expand path = do
      isDir <- doesDirectoryExist path
      if isDir
        then map (path </>) . sort . filter isStatFile <$> listDirectory path
        else pure [path]

-- | Where 'writeRunStats' writes a run's task records and statistics.
data RunStatsFiles = MkRunStatsFiles
  { recordsFile :: OsPath
  , statsFile   :: OsPath
  }

-- | A naming convention for 'RunStatsFiles': @task_records_<hash>_<time>.json@
-- (with its tasks' resolvers in @task_resolvers_<hash>_<time>.json@, see
-- 'writeTaskRecords') and @task_stats_<hash>_<time>.json@ in the given
-- directory. The hash is of
-- @name@ and the time is the given one, so that a later run of the same @name@
-- does not overwrite the files.
timestampedRunStatsFiles :: Binary a => OsPath -> a -> UTCTime -> RunStatsFiles
timestampedRunStatsFiles dir name time = MkRunStatsFiles
  { recordsFile = file "task_records"
  , statsFile   = file "task_stats"
  }
  where
    timeTag = fromString (formatTime defaultTimeLocale "%Y%m%dT%H%M%S%3Q" time)
    file tag = dir </> hashBasePath tag name <> "_" <> timeTag <.> "json"

-- | Write a run's task records and statistics, and add the statistics to the
-- given ones. A run with no records writes nothing.
writeRunStats
  :: (MonadIO m, RecordTask a)
  => RunStatsFiles -> StatsFiles -> [TaskRecord a] -> m StatsFiles
writeRunStats runFiles old records
  | null records = do
      Log.text "No task records to write"
      pure old
  | otherwise = do
      Log.info "Writing task records to file" runFiles.recordsFile
      writeTaskRecords runFiles.recordsFile records
      writeTaskStats runFiles.statsFile newStats
      pure MkStatsFiles
        { stats = newStats <> old.stats
        , files = old.files <> [runFiles.statsFile]
        }
  where
    newStats = foldMap recordToStats records

-- | Merge the statistics in the given stat files, each once (see
-- 'uniqueStatFiles'), into one file. Unlike 'readTaskStats', throws if a file
-- cannot be read, and then writes nothing.
mergeStatFiles :: MonadIO m => OsPath -> [OsPath] -> m ()
mergeStatFiles out statFiles = do
  files <- uniqueStatFiles statFiles
  Log.info "Merging task stats" files
  results <- liftIO $ traverse eitherReadFileStrict files
  case [ (file, e) | (file, Left e) <- zip files results ] of
    [] -> writeTaskStats out (mconcat [ stats | Right stats <- results ])
    failed -> liftIO $ ioError $ userError $
      "mergeStatFiles: cannot read stats files " <> show failed

-- | A stat key exists to group comparable observations, so that a curve can be
-- fitted to them. If almost every group holds a single observation, the key is
-- probably carrying fields that do not affect resource usage, and should be
-- reduced -- no amount of further running will make such statistics useful.
warnOnSingletonGroups :: MonadIO m => TaskAndFileStats -> m ()
warnOnSingletonGroups (MkTaskAndFileStats (MkTaskStats taskStats) _)
  | total == 0            = pure ()
  | singletons * 2 <= total = pure ()
  | otherwise             = Log.warn
      "Most stat groups hold a single observation, so no runtime curve can be \
      \fitted to them. The stat keys are probably not reduced enough \
      \(groups with one observation, of total)"
      (singletons, total)
  where
    total = Map.size taskStats
    singletons = length $ filter isSingleton $ map fold $ Map.elems taskStats
    isSingleton (MkTaskResourceMap m) =
      sum (map trialCount (Map.elems m)) <= (1 :: Int)
    trialCount r = maybe 0 (.numTrials) r.runtime
