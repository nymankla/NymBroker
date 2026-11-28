using NymBroker.Core.Message;

namespace NymBroker.Core.Filter;

public interface IMessageFilter
{
    /// <summary>
    /// Returns the context it was given (its properties may be changed in place), or null to discard the message.
    /// Returning a context of another type is a failure: the broker logs it at Error and the message is retried, like
    /// a filter that throws. A <see cref="Serialize.RawMessageContext"/> is accepted as a replacement.
    /// </summary>
    IMessageContext? Filter(IMessageContext context);
}
