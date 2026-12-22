package tech.ytsaurus.flow.state;

/**
 * State accessor with a timestamp in unsigned Unix seconds.
 *
 * @param <T> state value type.
 */
public abstract class TimestampedStateAccessor<T> implements StateAccessor<T> {
    public abstract long getTimestamp();

    public abstract void setTimestamp(long seconds);

    /**
     * Writes the timestamp only if it is later than the current timestamp in whole seconds.
     */
    public final void advanceTimestamp(long seconds) {
        if (Long.compareUnsigned(seconds, getTimestamp()) > 0) {
            setTimestamp(seconds);
        }
    }
}
