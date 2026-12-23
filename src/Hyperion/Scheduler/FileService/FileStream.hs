{-# LANGUAGE DeriveAnyClass      #-}
{-# LANGUAGE DerivingStrategies  #-}
{-# LANGUAGE LambdaCase          #-}
{-# LANGUAGE OverloadedRecordDot #-}

-- | The contents of a file over a TCP connection that is opened for this file
-- alone.
--
-- As messages of Cloud Haskell they would share one connection with everything
-- else that goes between the two processes, be read from it 4 KB at a time, and
-- wait in the receiver's memory if its disk is slower than the network.
module Hyperion.Scheduler.FileService.FileStream
  ( FileOffer (..)
  , FileStreamFailed (..)
  , ListenAddress
  , getListenAddress
  , sendToOneReceiver
  , receiveOfferedFile
  ) where

import Control.Distributed.Process    (NodeId (..), Process, getSelfNode)
import Control.Monad                  (unless, when)
import Control.Monad.Catch            (Exception, bracket, throwM)
import Control.Monad.IO.Class         (liftIO)
import Data.Binary                    (Binary)
import Data.ByteString                qualified as B
import Data.Word                      (Word16)
import GHC.Generics                   (Generic)
import Hyperion.Scheduler.Types       (FileSize (..))
import Network.Socket                 (AddrInfo (..), Family (AF_INET),
                                       HostAddress, SockAddr (..), Socket,
                                       SocketType (Stream), accept, bind, close,
                                       connect, defaultHints, defaultProtocol,
                                       getAddrInfo, getSocketName, listen,
                                       socket)
import Network.Socket.ByteString      (recv, sendAll)
import Network.Transport.TCP.Internal (decodeEndPointAddress)
import System.IO                      (Handle, hFileSize)
import System.Timeout                 (timeout)

-- | Where to read a file, and its size.
data FileOffer = MkFileOffer
  { address  :: !HostAddress
  , port     :: !Word16
  , fileSize :: !FileSize
  }
  deriving stock (Generic, Show)
  deriving anyclass (Binary)

-- | Why a file was not sent or received, other than an error of the disk or the
-- network, which is an 'IOError'.
newtype FileStreamFailed = MkFileStreamFailed String
  deriving stock (Show)
  deriving anyclass (Exception)

-- | The address at which this node offers files.
newtype ListenAddress = MkListenAddress HostAddress

-- | The address at which the other nodes already reach this one.
getListenAddress :: Process ListenAddress
getListenAddress = do
  NodeId endPoint <- getSelfNode
  liftIO $ case decodeEndPointAddress endPoint of
    Nothing -> throwM $ MkFileStreamFailed $ "No TCP address in " <> show endPoint
    Just (host, _, _) -> do
      found <- getAddrInfo (Just defaultHints { addrFamily = AF_INET, addrSocketType = Stream })
        (Just host) Nothing
      case map addrAddress found of
        SockAddrInet _ hostAddress : _ -> pure $ MkListenAddress hostAddress
        _ -> throwM $ MkFileStreamFailed $ "No IPv4 address for " <> host

withSocket :: (Socket -> Process a) -> Process a
withSocket = bracket (liftIO $ socket AF_INET Stream defaultProtocol) (liftIO . close)

-- | Send the file to the first process that connects to the offered address.
-- Returns the size of the file in the offer. The receiver checks that it gets as
-- much.
sendToOneReceiver :: ListenAddress -> Handle -> (FileOffer -> Process ()) -> Process FileSize
sendToOneReceiver (MkListenAddress hostAddress) file sendOffer = withSocket $ \listener -> do
  size <- liftIO $ fromIntegral <$> hFileSize file
  -- Port 0 stands for any free one.
  liftIO $ bind listener (SockAddrInet 0 hostAddress) >> listen listener 1
  liftIO (getSocketName listener) >>= \case
    SockAddrInet freePort _ ->
      sendOffer MkFileOffer { address = hostAddress, port = fromIntegral freePort, fileSize = size }
    other -> throwM $ MkFileStreamFailed $ "Not an IPv4 address: " <> show other
  liftIO $ bracket (acceptOne listener) close sendContents
  pure size
  where
    -- A receiver connects as soon as it has the offer, unless it is gone. One that
    -- comes too late fails, and can ask again.
    acceptOne listener = timeout (10 * 1000000) (accept listener) >>= \case
      Just (connection, _) -> pure connection
      Nothing -> throwM $ MkFileStreamFailed "The receiver did not connect within 10 seconds"
    sendContents connection = do
      chunk <- B.hGetSome file chunkSize
      unless (B.null chunk) $ sendAll connection chunk >> sendContents connection

-- | Write the contents of the offered file to the handle. Throws if the size is
-- not the offered one: the connection was lost, or the file has changed.
receiveOfferedFile :: FileOffer -> Handle -> Process ()
receiveOfferedFile offer file = withSocket $ \connection -> liftIO $ do
  connect connection $ SockAddrInet (fromIntegral offer.port) offer.address
  let
    receiveFrom received = do
      chunk <- recv connection chunkSize
      if B.null chunk then pure received
      else B.hPut file chunk >> receiveFrom (received + FileSize (B.length chunk))
  received <- receiveFrom 0
  when (received /= offer.fileSize) $ throwM $ MkFileStreamFailed $
    "Received " <> showBytes received <> " instead of " <> showBytes offer.fileSize
  where
    showBytes (FileSize bytes) = show bytes <> " bytes"

chunkSize :: Int
chunkSize = 256 * 1024
