package com.zx.quant.klineproxy.service.impl;

import com.zx.quant.klineproxy.client.BinanceFutureClient;
import com.zx.quant.klineproxy.client.model.BinanceFutureExchange;
import com.zx.quant.klineproxy.client.ws.client.BinanceFutureWebSocketClient;
import com.zx.quant.klineproxy.model.Kline;
import com.zx.quant.klineproxy.model.Ticker24Hr;
import com.zx.quant.klineproxy.model.config.KlineSyncConfigProperties;
import com.zx.quant.klineproxy.model.config.KlineSyncConfigProperties.BinanceFutureKlineSyncConfigProperties;
import com.zx.quant.klineproxy.model.config.KlineSyncConfigProperties.IntervalSyncFutureConfig;
import com.zx.quant.klineproxy.model.constant.Constants;
import com.zx.quant.klineproxy.service.ExchangeService;
import com.zx.quant.klineproxy.service.KlineService;
import com.zx.quant.klineproxy.service.stream.AbstractBinanceKlineStream;
import com.zx.quant.klineproxy.service.stream.BinanceContinuousKlineStream;
import com.zx.quant.klineproxy.util.ClientUtil;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.stereotype.Service;
import retrofit2.Call;

/**
 * future kline service impl
 * @author flamhaze5946
 */
@Slf4j
@EnableConfigurationProperties(BinanceFutureKlineSyncConfigProperties.class)
@Service("binanceFutureKlineService")
public class BinanceFutureKlineServiceImpl extends AbstractKlineService<BinanceFutureWebSocketClient>
    implements KlineService, InitializingBean {

  private static final String SERVICE_TYPE = "binanceFuture";

  private static final int MAKE_UP_KLINE_COUNT = 499;

  private static final int MAKE_UP_KLINE_WEIGHT = 2;

  private static final int TICKER_24HR_WEIGHT = 40;

  @Autowired
  private BinanceFutureKlineSyncConfigProperties klineSyncConfigProperties;

  @Autowired
  private ExchangeService<BinanceFutureExchange> exchangeService;

  @Autowired
  private BinanceFutureClient binanceFutureClient;

  private final BinanceContinuousKlineStream continuousKlineStream =
      new BinanceContinuousKlineStream(() -> exchangeService.queryExchange());

  private final List<AbstractBinanceKlineStream> klineStreams =
      List.of(ORDINARY_KLINE_STREAM, continuousKlineStream);

  @Override
  protected List<AbstractBinanceKlineStream> getKlineStreams() {
    return klineStreams;
  }

  @Override
  protected AbstractBinanceKlineStream getKlineStreamForInterval(String interval) {
    Map<String, IntervalSyncFutureConfig> intervals = klineSyncConfigProperties.getIntervalSyncConfigs();
    IntervalSyncFutureConfig config = intervals != null ? intervals.get(interval) : null;
    return config != null && config.isUseContinuousKlineStream() ? continuousKlineStream : ORDINARY_KLINE_STREAM;
  }

  @Override
  protected String buildSupplementalKlineSubscriptionTopic(String symbol, String interval) {
    // shortcut: the topic cache keys on the trading symbol set, not on contract types, which Binance does not change for a listed symbol.
    return continuousKlineStream.tradFiTopic(symbol, interval);
  }

  @Override
  public List<Kline> queryKlines0(String symbol, String interval, Long startTime, Long endTime, Integer limit) {
    Call<List<Object[]>> klinesCall = binanceFutureClient.getKlines(symbol, interval, startTime, endTime, getLimit(limit));
    List<Object[]> responseBody = ClientUtil.getResponseBody(klinesCall,
        () -> rateLimitManager.stopAcquire(Constants.BINANCE_FUTURE_KLINES_FETCHER_RATE_LIMITER_NAME, 1000 * 30));
    return Objects.requireNonNull(responseBody).stream()
        .map(this::serverKlineToKline)
        .collect(Collectors.toList());
  }

  @Override
  protected List<Ticker24Hr> queryTicker24Hrs0() {
    Call<List<Ticker24Hr>> ticker24hrCall = binanceFutureClient.getTicker24hr();
    return ClientUtil.getResponseBody(ticker24hrCall,
        () -> rateLimitManager.stopAcquire(Constants.BINANCE_FUTURE_KLINES_FETCHER_RATE_LIMITER_NAME, 1000 * 30));
  }

  @Override
  protected List<Ticker24Hr> queryTicker24HrsBySymbols(java.util.Collection<String> symbols) {
    if (symbols.size() != 1) {
      return List.of();
    }
    String symbol = symbols.iterator().next();
    rateLimitManager.acquire(getRateLimiterName(), getTicker24HrsWeight());
    Call<Ticker24Hr> ticker24HrCall = binanceFutureClient.getSymbolTicker24hr(symbol);
    Ticker24Hr ticker24Hr = ClientUtil.getResponseBody(ticker24HrCall,
        () -> rateLimitManager.stopAcquire(Constants.BINANCE_FUTURE_KLINES_FETCHER_RATE_LIMITER_NAME, 1000 * 30));
    return ticker24Hr == null ? List.of() : List.of(ticker24Hr);
  }

  @Override
  protected List<com.zx.quant.klineproxy.model.Ticker<?>> queryTickers0() {
    rateLimitManager.acquire(getRateLimiterName(), 2);
    Call<List<com.zx.quant.klineproxy.model.Ticker.BigDecimalTicker>> tickerCall = binanceFutureClient.getTickerPrices();
    List<com.zx.quant.klineproxy.model.Ticker.BigDecimalTicker> tickers = ClientUtil.getResponseBody(tickerCall,
        () -> rateLimitManager.stopAcquire(Constants.BINANCE_FUTURE_KLINES_FETCHER_RATE_LIMITER_NAME, 1000 * 30));
    return tickers == null ? List.of() : List.copyOf(tickers);
  }

  @Override
  protected List<com.zx.quant.klineproxy.model.Ticker<?>> queryTickersBySymbols(java.util.Collection<String> symbols) {
    if (symbols.size() != 1) {
      return List.of();
    }
    String symbol = symbols.iterator().next();
    rateLimitManager.acquire(getRateLimiterName(), 1);
    Call<com.zx.quant.klineproxy.model.Ticker.BigDecimalTicker> tickerCall =
        binanceFutureClient.getSymbolTickerPrice(symbol);
    com.zx.quant.klineproxy.model.Ticker.BigDecimalTicker ticker = ClientUtil.getResponseBody(tickerCall,
        () -> rateLimitManager.stopAcquire(Constants.BINANCE_FUTURE_KLINES_FETCHER_RATE_LIMITER_NAME, 1000 * 30));
    return ticker == null ? List.of() : List.of(ticker);
  }

  @Override
  protected long getServerTime() {
    return exchangeService.queryServerTime();
  }

  /**
   * The host clock, never behind the server-time estimate. That estimate is taken when the /time
   * response arrives, so it trails the true time by about half a round trip: a bulk request just
   * after the hour was answered with the previous hour (docs/boundary-clock-bias-20260930.md).
   * {@code kline.bulk.hostClockBoundary=false} restores the server-time decision.
   */
  @Override
  protected long getBoundaryTime() {
    return hostClockBoundaryTime();
  }

  @Override
  protected String getRateLimiterName() {
    return Constants.BINANCE_FUTURE_KLINES_FETCHER_RATE_LIMITER_NAME;
  }

  @Override
  protected java.util.Set<String> getTradingSymbols() {
    return exchangeService.querySymbolSet();
  }

  @Override
  protected List<String> getSymbols() {
    return exchangeService.querySymbols();
  }

  @Override
  protected KlineSyncConfigProperties getSyncConfig() {
    return klineSyncConfigProperties;
  }

  @Override
  protected int getMakeUpKlinesLimit() {
    return MAKE_UP_KLINE_COUNT;
  }

  @Override
  protected int getMakeUpKlinesWeight() {
    return MAKE_UP_KLINE_WEIGHT;
  }

  @Override
  protected int getTicker24HrsWeight() {
    return TICKER_24HR_WEIGHT;
  }

  @Override
  protected String getServiceType() {
    return SERVICE_TYPE;
  }

  @Override
  protected String getPersistenceServiceCode() {
    return "future";
  }
}
