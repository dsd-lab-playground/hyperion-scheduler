{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE NoFieldSelectors      #-}
{-# LANGUAGE OverloadedRecordDot   #-}
{-# LANGUAGE OverloadedStrings     #-}

module Hyperion.Scheduler.RunTasks.ProgressMap where

import Data.Aeson                     (Series, object, (.=))
import Data.Aeson.Key                 qualified as Key
import Data.Map.Strict                (Map)
import Data.Map.Strict                qualified as Map
import Data.Set                       (Set)
import Data.Set                       qualified as Set
import Hyperion.Scheduler.Task.IsTask (IsTask (..), Tag)

data Progress = MkProgress
  { completed :: Int
  , total     :: Int
  } deriving (Eq, Ord, Show)

type ProgressMap = Map (Maybe Tag) Progress

noProgressYet :: Int -> Progress
noProgressYet n = MkProgress 0 n

-- | Given a set of tasks, make a tally of the number of tasks with
-- each tag, with no completed tasks yet.
fromTasksTodo :: IsTask a => Set a -> ProgressMap
fromTasksTodo tasks =
  fmap noProgressYet $
  Map.fromListWith (+) $ do
  t <- Set.toList tasks
  pure (taskTag t, 1)

-- | Update a Progress Map to account for a finished task
update :: IsTask a => a -> ProgressMap -> ProgressMap
update task =
  Map.adjust (\p -> p { completed = p.completed + 1 }) (taskTag task)

-- | Determine if all tasks have been completed
isFinished :: ProgressMap -> Bool
isFinished = all (\p -> p.completed == p.total)

-- | The progress as fields of a log entry: for each tag, how many tasks are done
-- and how many there are.
fields :: ProgressMap -> [Series]
fields progressMap =
  [ Key.fromText tag .= object [ "done" .= progress.completed, "total" .= progress.total ]
  | (Just tag, progress) <- Map.toList progressMap ]
