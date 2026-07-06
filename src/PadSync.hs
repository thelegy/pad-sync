{-# LANGUAGE OverloadedLists #-}

module PadSync (main) where

import Data.Aeson (ToJSON(..), FromJSON(..), throwDecodeStrict)
import Data.Array qualified as Array
import Data.ByteString qualified as BS
import Data.ByteString.Lazy qualified as BSL
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text qualified as T
import Data.Text.Encoding qualified as T
import Data.Text.IO qualified as T
import Data.Time (UTCTime, zonedTimeToUTC)
import Data.Time.Format.ISO8601 (iso8601ParseM)
import GHC.Records (HasField (..))
import Network.HTTP.Client as HTTP
import Network.HTTP.Client.TLS as HTTP
import Network.Wai.Handler.Warp
import Quasar
import Quasar.Exceptions (FailedToAttachResource, ExceptionSink)
import Quasar.Observable.Core
import Quasar.Observable.Lift (liftObservableT, liftObservable)
import Quasar.Observable.List (ObservableList, ObservableListVar)
import Quasar.Observable.List qualified as ObservableList
import Quasar.Observable.Loading (stripLoading, StripLoading(..))
import Quasar.Observable.Map (ObservableMap, ObservableMapVar)
import Quasar.Observable.Map qualified as ObservableMap
import Quasar.Observable.ObservableVar (ObservableVar)
import Quasar.Observable.ObservableVar qualified as ObservableVar
import Quasar.Observable.Set (ObservableSet, ObservableSetVar)
import Quasar.Observable.Set qualified as ObservableSet
import Quasar.Prelude
import Quasar.Timer (newDelay, TimerCancelled)
import Quasar.Utils.TOnce
import Quasar.Web
import Quasar.Web.Server (toWaiApplication)
import System.Directory (createDirectoryIfMissing, listDirectory, setCurrentDirectory, doesFileExist)
import System.Exit (ExitCode (..))
import System.IO qualified as IO
import System.IO.Error (catchIOError, isDoesNotExistError)
import System.Process.Typed qualified as P
import Text.Interpolation.Nyan (int, rmode')
import Text.Regex.TDFA hiding (Regex, makeRegex, makeRegexM)
import Text.Regex.TDFA qualified as Regex
import Quasar.Observable.Subject (newLoadingSubject, Subject, changeSubject)
import Quasar.Utils.Fix (mfixTVar)


class ObservableShow a where
  showO :: a -> Observable NoLoad '[] Text


type DecoupleObservableState e c v = (PendingChange Load (ObservableResult e c) v, LastChange Load)
decoupleObservableT ::
  forall e r xs c v.
  (
    FailedToAttachResource :< xs,
    ObservableContainer c v,
    ContainerConstraint Load e c v (Subject Load e c v)
  ) =>
  ObservableT Load e c v ->
  QuasarSTMc r xs (ObservableT Load e c v)
decoupleObservableT x = do
  subject <- newLoadingSubject
  mfixTVar \var -> do
    asyncSTM_ (thread subject var)
    (disposer, initialState) <- liftSTMc $ attachObserver# x (handler subject var)
    collectResource disposer
    pure (toObservableT subject, (initialPendingChange initialState, LastChangeLoadingCleared))
  where
  sendPending ::
    MonadSTMc NoRetry '[] m =>
    Subject Load e c v ->
    TVar (DecoupleObservableState e c v) ->
    DecoupleObservableState e c v ->
    m Bool
  sendPending subject var (pendingChange, lastChange) = do
    case changeFromPending Live pendingChange lastChange of
      Nothing -> pure False
      Just (change, newPendingChange, newLastChange) -> do
        writeTVar var (newPendingChange, newLastChange)
        changeSubject subject change
        pure True
  thread ::
    Subject Load e c v ->
    TVar (DecoupleObservableState e c v) ->
    QuasarIO ()
  thread subject var = forever $ atomically do
    (pendingChange, lastChange) <- readTVar var
    unlessM (sendPending subject var (pendingChange, lastChange)) retry
  handler ::
    Subject Load e c v ->
    TVar (DecoupleObservableState e c v) ->
    ObservableChange Load (ObservableResult e c) v ->
    STMc NoRetry '[] ()
  handler subject var change@ObservableChangeLoadingClear = do
    (pendingChange, lastChange) <- readTVar var
    void $ sendPending subject var (updatePendingChange change pendingChange, lastChange)
  handler subject var change@ObservableChangeLoadingUnchanged = do
    (pendingChange, lastChange) <- readTVar var
    void $ sendPending subject var (updatePendingChange change pendingChange, lastChange)
  handler subject var incomingChange = do
    queueLogInfo "whoops"
    (pendingChange, lastChange) <- readTVar var
    void $ sendPending subject var (updatePendingChange ObservableChangeLoadingUnchanged pendingChange, lastChange)
    (pendingChange2, lastChange2) <- readTVar var
    writeTVar var (updatePendingChange incomingChange pendingChange2, lastChange2)



decoupleObservableSet ::
  forall l e r xs v.
  (
    FailedToAttachResource :< xs,
    Ord v
  ) =>
  ObservableSet l e v ->
  QuasarSTMc r xs (ObservableSet Load e v)
decoupleObservableSet x = ObservableSet.toObservableSet <$> decoupleObservableT (liftObservableT (toObservableT x))





data Regex = Regex Text Regex.Regex

instance Show Regex where
  show (Regex text _) = T.unpack text

instance ToJSON Regex where
  toJSON (Regex text _) = toJSON text

instance FromJSON Regex where
  parseJSON value = do
    str <- parseJSON value
    regex <- Regex.makeRegexM str
    pure $ Regex str regex

makeRegex :: Text -> Maybe Regex
makeRegex regex = Regex regex <$> Regex.makeRegexM regex

instance RegexLike Regex Text where
  matchAll (Regex _ regex) = matchAll regex
  matchOnce (Regex _ regex) = matchOnce regex
  matchTest (Regex _ regex) = matchTest regex
  matchCount (Regex _ regex) = matchCount regex
  matchOnceText (Regex _ regex) = matchOnceText regex
  matchAllText (Regex _ regex) = matchAllText regex








class IsJob j where
  type JobRequest j :: Type
  type JobResponse j :: Type
  fulfillJob :: proxy j -> JobRequest j -> QuasarIO (JobResponse j)

type JobT :: Type -> Type
data JobT j = IsJob j => JobT (TOnce (JobRequest j) (JobResponse j))

performJobT :: forall j. IsJob j => JobT j -> QuasarIO ()
performJobT job = do
  let (JobT var) = job
  readTOnceIO var >>= \case
    Right _ -> traceIO "try to handle an already fulfilled job"
    Left request -> do
      response <- fulfillJob job request
      atomically $ finalizeTOnce var response

data Job = forall j. IsJob j => Job (JobT j)

runJob :: forall (j :: Type) m. (MonadIO m, MonadAwait m, IsJob j) => TQueue Job -> JobRequest j -> m (JobResponse j)
runJob queue request = do
  var <- newTOnceIO @m @(JobRequest j) @(JobResponse j) request
  atomicallyC $ writeTQueue queue $ Job (JobT var :: JobT j)
  await var

performJob :: Job -> QuasarIO ()
performJob (Job job) = performJobT job


data ImportPlatformJob
instance IsJob ImportPlatformJob where
  type JobRequest ImportPlatformJob = Text
  type JobResponse ImportPlatformJob = Map Text (Text, UTCTime)
  fulfillJob _ dir = do
    logDebug [int||-> ImportPlatformJob (#{dir})|]
    dirContent <- liftIO $ catchIOError
      (listDirectory (T.unpack dir))
      (\e -> if isDoesNotExistError e then pure mempty else throwIO e)
    logInfo . show $ dirContent
    Map.fromList . concat <$> forM dirContent \name -> do
      let path = [int||#{dir}/#{name}|]
      isFile <- liftIO $ doesFileExist path
      if isFile
        then do
          modTime <- gitModTime path
          content <- liftIO $ T.readFile path
          pure [(T.pack path, (content, modTime))]
        else pure []







type Link = Text

data LinkStorage = LinkStorage {
  var :: ObservableMapVar Unique (ObservableSet Load '[] Link),
  links :: ObservableSet Load '[] Link
  }

instance ToObservableT Load '[] Set Link LinkStorage where
  toObservableT e = toObservableT e.links

newLinkStorageIO :: QuasarIO LinkStorage
newLinkStorageIO = do
  var <- ObservableMap.newVarIO mempty
  let linkSets = evaluateObservable (ObservableMap.values (ObservableMap.toObservableMap var))
  links <- quasarAtomicallyC do
    let a = --ObservableSet.skipUpdateIfEqual $ (<> mempty) $
          ObservableSet.bindObservable (liftObservable linkSets) (foldl (<>) mempty)
    liftSTMc $ ObservableSet.attachForEach
      (\x -> x <$ queueLogDebug [int||Add Link: #{x}|])
      (\x -> queueLogDebug [int||Remove Link #{x}|])
      a
    x <- decoupleObservableSet a
    ObservableSet.share x
  pure LinkStorage {var, links}

toLinkKey :: Text -> Text
toLinkKey link =
  case T.stripPrefix "https://" link of
    Just suffix -> suffix
    Nothing -> fromMaybe link (T.stripPrefix "http://" link)

registerLinks :: MonadSTMc NoRetry '[] m => Quasar -> LinkStorage -> ObservableSet Load '[] Text -> m TDisposer
registerLinks quasar linkStorage linkSet = do
  unique <- newUniqueSTM
  ObservableMap.insertVar linkStorage.var unique linkSet
  disposer <- newTDisposer $ ObservableMap.deleteVar linkStorage.var unique
  tryAttachResource quasar.resourceManager disposer
  pure disposer


extractLinksFromRegex :: Regex.Regex -> Text -> [Text]
extractLinksFromRegex regex = Regex.getAllTextMatches . Regex.match regex

addProtocol :: Text -> Text
addProtocol x
 | T.isPrefixOf "https://" x = x
 | T.isPrefixOf "http://" x = x
 | otherwise = [int|t|https://#{x}|]



type IsProvider :: Type -> Constraint
class IsProvider p where
  extractLinks :: p -> Text -> [Link]
  providerName :: p -> Text


data ProviderHedgedoc = ProviderHedgedoc
instance IsProvider ProviderHedgedoc where
  extractLinks ProviderHedgedoc _ = undefined
  providerName ProviderHedgedoc = "hedgedoc"


data ProviderEtherpad = ProviderEtherpad
instance IsProvider ProviderEtherpad where
  extractLinks ProviderEtherpad = fmap addProtocol . extractLinksFromRegex (Regex.makeRegex
    [int|t|(www\\.|https?://)[^[:space:]]+|])
  providerName ProviderEtherpad = "etherpad"


data Provider = forall p. IsProvider p => Provider p

instance Show Provider where
  show (Provider p) = T.unpack $ providerName p

instance IsProvider Provider where
  extractLinks (Provider p) = extractLinks p
  providerName (Provider p) = providerName p

instance ToJSON Provider where
  toJSON (Provider p) = toJSON (providerName p)

instance FromJSON Provider where
  parseJSON "etherpad" = pure $ Provider ProviderEtherpad
  parseJSON "hedgedoc" = pure $ Provider ProviderHedgedoc
  parseJSON value = do
    str :: Text <- parseJSON value
    fail [int||Failed to parse unknown provider #{str}|]



extractDocumentsLinks :: Provider -> ObservableList Load '[] Document -> STMc NoRetry '[] (ObservableSet Load '[] Link)
extractDocumentsLinks provider documents = do
  queueLogDebug "Foo"
  void $ ObservableList.attachForEach
    (\x -> do
      (Identity y) <- readObservableT x.contentVar
      queueLogDebug [int||Foo Add: #{y}|]
      pure x
    )
    (\x -> do
      (Identity y) <- readObservableT x.contentVar
      queueLogDebug [int||Foo Remove: #{y}|]
    )
    documents
  ObservableSet.share $ ObservableSet.bindObservable
    (evaluateObservable documents)
    (foldl (<>) mempty . fmap extractDocumentLinks)
  where
  extractDocumentLinks :: Document -> ObservableSet Load '[] Link
  extractDocumentLinks document =
    ObservableSet.lift $ ObservableSet.skipUpdateIfEqual (linkSet <> mempty)
    where
    links = extractLinks provider <$> documentContent document
    linkSet = ObservableSet.bindObservable links ObservableSet.fromList






data Document = Document {
  contentVar :: ObservableVar NoLoad '[] Text,
  lastUpdateVar :: ObservableVar NoLoad '[] UTCTime
}

instance ObservableShow Document where
  showO document = do
    [int|m|
      #{documentLastUpdate document}
      #{documentContent document}
    |]

documentContent :: Document -> Observable NoLoad '[] Text
documentContent document = toObservable document.contentVar

documentLastUpdate :: Document -> Observable NoLoad '[] UTCTime
documentLastUpdate document = toObservable document.lastUpdateVar







data PlatformSpec = PlatformSpec {
  name :: Text,
  regex :: Regex,
  provider :: Provider
  } deriving stock (Generic, Show)

instance ToJSON PlatformSpec
instance FromJSON PlatformSpec

data Platform = Platform {
  name :: Text,
  regex :: Regex,
  documents :: ObservableMap Load '[] Text Document,
  links :: ObservableSet Load '[] Link
  }

instance ObservableShow Platform where
  showO Platform {name, regex, links} =
    [int|m|
      #{pure name}
      :
      #{pure $ show $ regex}
      :
      #{stripLoading 0 (ObservableSet.count links)}
    |]
    --  :
    --  #{show <$> stripLoading ["LOADING"] (evaluateObservable (ObservableSet.asObservableList links))}

type PlatformStorage = ObservableMap NoLoad '[] Text Platform

deriving newtype instance ToObservableT NoLoad '[] (Map Text) Platform PlatformStorage

newPlatformStorage :: TQueue Job -> LinkStorage -> ObservableList NoLoad '[] PlatformSpec -> QuasarSTMc NoRetry '[FailedToAttachResource] PlatformStorage
newPlatformStorage jobQueue linkStorage specs = go =<< ObservableMap.newVar mempty
  where
  go :: ObservableMapVar Text (Platform, Disposer) -> QuasarSTMc NoRetry '[FailedToAttachResource] PlatformStorage
  go var = do
    quasar <- askQuasar
    collectResource =<< liftSTMc (ObservableList.attachForEach (addPlatform quasar) removePlatform specs)
    pure $ fst <$> ObservableMap.toObservableMap var
    where
      addPlatform :: Quasar -> PlatformSpec -> STMc NoRetry '[] Text
      addPlatform quasar spec = do
        let activeDocuments =
              ObservableSet.mapMaybe (fmap ((<> ".md") . T.intercalate "-" . fmap fst . drop 1 . Array.elems . \(_, x, _) -> x) . matchOnceText spec.regex) linkStorage.links
        documentsPromise <- newPromise
        let documents =
              ObservableMap.bindObservable
                (toObservable documentsPromise)
                (ObservableMap.liftObservableMap . ObservableMap.toObservableMap)
        disposer <- getDisposer <$> unmanagedAsyncSTM quasar.exceptionSink do
          initialDocuments <- runJob @ImportPlatformJob jobQueue spec.name >>= mapM \(content, modTime) -> do
            contentVar <- ObservableVar.newObservableVarIO content
            lastUpdateVar <- ObservableVar.newObservableVarIO modTime
            pure Document {contentVar, lastUpdateVar}
          logInfo $ "job done: " -- <> show x
          fulfillPromiseIO documentsPromise =<< ObservableMap.newVarIO initialDocuments
          pure () -- TODO
        tryAttachResource quasar.resourceManager disposer
        links <- extractDocumentsLinks spec.provider (ObservableMap.values (ObservableMap.bindObservable (evaluateObservable activeDocuments) \x -> ObservableMap.filterWithKey (\k _ -> Set.member k x) documents))
        ObservableSet.attachForEach
          (\x -> x <$ queueLogDebug [int||Platform Add Link: #{x}|])
          (\x -> queueLogDebug [int||Platform Remove Link #{x}|])
          links
        void $ registerLinks quasar linkStorage links
        let platform = Platform {name=spec.name, regex=spec.regex, documents, links}
        ObservableMap.insertVar var spec.name (platform, disposer)
        pure spec.name
      removePlatform :: Text -> STMc NoRetry '[] ()
      removePlatform name = undefined

-- | Links not handled by one of the platforms
otherLinks :: PlatformStorage -> LinkStorage -> ObservableSet Load '[] Link
otherLinks platformsO linkStorage = do
  ObservableSet.bindObservable (liftObservable $ evaluateObservable platformsO) \platforms -> do
    let platformRegexes = (\x -> x.regex) <$> toList platforms
    ObservableSet.filter (\link -> not $ any (`matchTest` link) platformRegexes) linkStorage.links

newtype Process = Process (Async (ExitCode, BSL.ByteString, BSL.ByteString))

deriving newtype instance ToFuture '[AsyncException, AsyncDisposed] (ExitCode, BSL.ByteString, BSL.ByteString) Process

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

git' :: Int -> [Text] -> QuasarIO (ExitCode, BSL.ByteString, BSL.ByteString)
git' timeout args = do
  timer <- newDelay (timeout * 1_000_000)
  process <- runProcess $ P.proc "git" (T.unpack <$> args)
  let
    timerFuture :: Future '[AsyncException, AsyncDisposed, TimerCancelled] ()
    timerFuture = relaxFuture (toFuture timer)
    processFuture :: Future '[AsyncException, AsyncDisposed, TimerCancelled] (ExitCode, BSL.ByteString, BSL.ByteString)
    processFuture = relaxFuture (toFuture process)
  atomicallyC (eitherFuture timerFuture processFuture) >>= await >>= \case
    Left () -> fail [int||git command timeouted (#{args})|]
    Right x@(_, stdout, stderr) -> do
      let stdoutText = T.decodeUtf8Lenient $ BSL.toStrict stdout
      let stderrText = T.decodeUtf8Lenient $ BSL.toStrict stderr
      let newline = "\n" :: Text
      logInfo [int|sn|
        [git #{intercalate " " args}]:
        #{T.strip (T.strip stdoutText <> newline <> T.strip stderrText)}
        |]
      pure x

git :: Int -> [Text] -> QuasarIO (BSL.ByteString, BSL.ByteString)
git timeout args = do
  (exitCode, stdout, stderr) <- git' timeout args
  case exitCode of
    ExitSuccess -> pure ()
    ExitFailure code -> do
      fail [int||git command exited with unclean exitCode: #{code} (#{args})|]
  pure (stdout, stderr)


gitModTime :: FilePath -> QuasarIO UTCTime
gitModTime path = do
  (stdout, _) <- git 10 ["log", "-1", "--pretty=%cI", T.pack path]
  case T.decodeUtf8' $ BSL.toStrict stdout of
    Left e -> throwC e
    Right str -> do
      zonedTimeToUTC <$> iso8601ParseM (T.unpack $ T.strip str)

processEtherpad :: Text -> IO ()
processEtherpad url = do
  manager <- HTTP.newTlsManager

  request <- parseRequest (T.unpack url <> "/export/txt")

  print request

  withResponse request manager \response -> do
    Right x <- T.decodeUtf8' <$> HTTP.responseBody response
    putStrLn (T.unpack x)

importJSON :: FromJSON a => FilePath -> QuasarIO (Maybe a)
importJSON path = do
  liftIO (doesFileExist path) >>= \case
    False -> pure Nothing
    True -> Just <$> (throwDecodeStrict =<< liftIO (BS.readFile path))

data SyncState = SyncState {
  gitDir :: FilePath,

  jobQueue :: TQueue Job,

  roots :: ObservableSetVar Text,

  platformSpecs :: ObservableListVar PlatformSpec,
  platforms :: PlatformStorage,

  links :: LinkStorage
  }

prepareGitRepo :: QuasarIO SyncState
prepareGitRepo = do
  let gitDir = "/tmp/koma-pad-archiv" :: FilePath
  let remote = "git@github.com:Die-KoMa/pad-archiv.git" :: Text
  let branch = "test" :: Text
  -- create and sync dir
  liftIO $ createDirectoryIfMissing True gitDir
  liftIO $ setCurrentDirectory gitDir
  git 10 ["init", "."]
  git' 10 ["remote", "remove", "origin"]
  git 10 ["remote", "add", "origin", remote]
  git 600 ["fetch", "origin"]
  git 30 ["switch", branch]
  git 30 ["reset", "--hard", "origin/" <> branch]

  jobQueue <- newTQueueIO

  roots <- ObservableSet.newVarIO . fromMaybe [] =<< importJSON "roots.json"
  platformSpecs <- ObservableList.newVarIO . fromMaybe [] =<< importJSON "platforms.json"

  links <- newLinkStorageIO

  quasar <- askQuasar

  atomicallyC $ registerLinks quasar links (ObservableSet.lift $ ObservableSet.toObservableSet roots)

  --platforms <- pure mempty
  platforms <- quasarAtomicallyC $ liftQuasarSTMc $ newPlatformStorage jobQueue links $ ObservableList.toObservableList platformSpecs

  pure SyncState {gitDir, jobQueue, roots, platformSpecs, platforms, links}


handleGitRepo :: SyncState -> QuasarIO a
handleGitRepo syncState = do
  liftIO $ createDirectoryIfMissing True syncState.gitDir
  forever do
    job <- atomically $ readTQueue syncState.jobQueue
    performJob job

main :: IO ()
main = runQuasarAndExit do
  atomically $ writeTVar globalLogger.logLevel LogLevelDebug
  syncState <- prepareGitRepo

  handleGitAsync <- async (handleGitRepo syncState)

  let section name children = domElement "div" mempty (ObservableList.fromList [domElement "h2" mempty (ObservableList.fromList [textNode name]), domElement "ul" mempty children])

  let rootDiv =
        domElement
          "div"
          mempty
          ( ObservableList.fromList
              [ section "Platforms" ((\x -> textElement "li" mempty (showO x)) <$> ObservableMap.values syncState.platforms),
                section "Links" ((\x -> textElement "li" mempty (pure x)) <$> (ObservableList.toObservableList . ObservableList.stripLoading ["LOADING"] . ObservableSet.toObservableList $ syncState.links)),
                section "Roots" ((\x -> textElement "li" mempty (pure x)) <$> ObservableSet.toObservableList syncState.roots)
              ]
          )

  webAppAsync <- async (liftIO $ runSettings settings $ toWaiApplication rootDiv)

  await =<< atomicallyC (anyFuture [toFuture handleGitAsync, toFuture webAppAsync])

  where
    port :: Port
    port = 9013
    settings =
      setBeforeMainLoop (IO.hPutStrLn IO.stderr ("Listening on port " <> show port))
        $ setTimeout 300 $ setPort port defaultSettings
