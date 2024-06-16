{-# LANGUAGE OverloadedLists #-}

module PadSync (main) where


import Data.ByteString.Lazy qualified as BSL
import Data.Map.Strict (Map)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Text.Encoding qualified as T
import GHC.Records (HasField(..))
import Network.HTTP.Client as HTTP
import Network.HTTP.Client.TLS as HTTP
import Network.Wai.Handler.Warp
import Quasar
import Quasar.Exceptions (FailedToAttachResource)
import Quasar.Observable.Core
import Quasar.Observable.List qualified as ObservableList
import Quasar.Observable.Map (ObservableMap, ObservableMapVar)
import Quasar.Observable.Map qualified as ObservableMap
import Quasar.Prelude
import Quasar.Web
import Quasar.Web.Server (toWaiApplication)
import System.Exit (ExitCode)
import System.IO qualified as IO
import System.Process.Typed qualified as P
import Text.Regex.TDFA
import Text.Regex.TDFA.Text qualified as Regex


data Link = Link {
    link :: Text
  }

newtype LinkStorage = LinkStorage (ObservableMapVar Text Link)

deriving newtype instance ToObservableT NoLoad '[] (Map Text) Link LinkStorage

newLinkStorageIO :: MonadIO m => m LinkStorage
newLinkStorageIO = LinkStorage <$> ObservableMap.newVarIO mempty



data Platform = Platform {
    name :: Text,
    regex :: Regex,
    links :: ObservableMap NoLoad '[] Text Link,
    disposer :: Disposer
  }

instance Disposable Platform where
  getDisposer x = x.disposer

newtype Platforms = Platforms (ObservableMapVar Text Platform)

deriving newtype instance ToObservableT NoLoad '[] (Map Text) Platform Platforms

addPlatform :: Platforms -> LinkStorage -> Text -> Regex -> QuasarSTMc NoRetry '[FailedToAttachResource] ()
addPlatform (Platforms platforms) linkStorage name regex = do
  let links = ObservableMap.filterWithKey (\key _ -> regexMatches key regex) (ObservableMap.toObservableMap linkStorage)
  disposer <- getDisposer <$> asyncSTM do
    undefined
  let platform = Platform {name, regex, links, disposer}
  ObservableMap.insertVar platforms name platform

-- | Links not handled by one of the platforms
otherLinks :: Platforms -> LinkStorage -> ObservableMap NoLoad '[] Text Link
otherLinks platformsO linkStorage = do
  ObservableMap.bindObservable (evaluateObservable (toObservableT platformsO)) \platforms -> do
    let platformRegexes = (\x -> x.regex) <$> toList platforms
    let links = ObservableMap.toObservableMap linkStorage
    ObservableMap.filterWithKey (\key _ -> not $ any (regexMatches key) platformRegexes) links

regexMatches :: Text -> Regex -> Bool
regexMatches x regex = either (const True) isNothing (Regex.execute regex x)



data Process = Process (Async (ExitCode, BSL.ByteString, BSL.ByteString))

instance HasField "exitCode" Process (Future '[AsyncException, AsyncDisposed] ExitCode) where
  getField (Process proc) = do
    (exitCode, _stdout, _stderr) <- toFuture proc
    pure exitCode

instance HasField "stdout" Process (Future '[AsyncException, AsyncDisposed] BSL.ByteString) where
  getField (Process proc) = do
    (_exitCode, stdout, _stderr) <- toFuture proc
    pure stdout

instance HasField "stderr" Process (Future '[AsyncException, AsyncDisposed] BSL.ByteString) where
  getField (Process proc) = do
    (_exitCode, _stdout, stderr) <- toFuture proc
    pure stderr

runProcess :: P.ProcessConfig stdin () () -> QuasarIO Process
runProcess processSpec = do
  let processSpec1 = P.setStdout P.byteStringOutput processSpec
  let processSpec2 = P.setStderr P.byteStringOutput processSpec1
  Process <$> async do
    liftIO $ P.withProcessWait processSpec2 \proc -> do
      atomically do
        exitCode <- P.waitExitCodeSTM proc
        stdout <- P.getStdout proc
        stderr <- P.getStderr proc
        pure (exitCode, stdout, stderr)

processEtherpad :: Text -> IO ()
processEtherpad url = do
  manager <- HTTP.newTlsManager

  request <- parseRequest (T.unpack url <> "/export/txt")

  print request

  withResponse request manager \response -> do
    Right x <- T.decodeUtf8' <$> HTTP.responseBody response
    putStrLn (T.unpack x)

data SyncState = SyncState {
    writeRequests :: TVar [()]
  }

newSyncState :: QuasarIO SyncState
newSyncState = do
  writeRequests <- newTVarIO []
  pure SyncState {writeRequests}

handleGitRepo :: SyncState -> FilePath -> QuasarIO a
handleGitRepo syncState gitDir = do
  -- create and sync dir
  -- load data
  forever do
    -- process writes
    () <- atomically do
      retry
    pure ()


main :: IO ()
main = runQuasarAndExit do
  root <- liftIO $ T.strip . T.pack <$> readFile "root.txt"

  syncState <- newSyncState

  linkStorage <- newLinkStorageIO

  platforms <- Platforms <$> ObservableMap.newVarIO mempty

  quasarAtomicallyC $ liftQuasarSTMc $ addPlatform platforms linkStorage "foobar" undefined

  async_ (handleGitRepo syncState "/tmp/koma-pad-sync")

  liftIO $ print root

  liftIO $ processEtherpad root

  roots <- ObservableList.newVarIO [root]

  --git_proc <- runProcess "git --help"
  --x <- await git_proc.stdout
  --liftIO $ print x

  let section name children = domElement "div" mempty (ObservableList.fromList [domElement "h2" mempty (ObservableList.fromList [textNode name]), domElement "ul" mempty children])

  let rootDiv =
        domElement
          "div"
          mempty
          ( ObservableList.fromList
              [
              section "Platforms" ((\x -> textElement "li" mempty (pure x.name)) <$> ObservableMap.values (ObservableMap.toObservableMap platforms)),
              section "Links" ((\x -> textElement "li" mempty (pure x.link)) <$> ObservableMap.values (ObservableMap.toObservableMap linkStorage))
              ]
          )

  liftIO $ runSettings settings $ toWaiApplication rootDiv
  where
    port :: Port
    port = 9013
    settings =
      setBeforeMainLoop (IO.hPutStrLn IO.stderr ("Listening on port " <> show port))
        $ setPort port defaultSettings
