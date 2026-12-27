namespace NymBroker.Core.Factory;

public sealed partial class NymBrokerBuilder
{
    public void Build()
    {
        if (_built)
            throw new InvalidOperationException("NymBrokerBuilder.Build() can only be called once.");

        new BuildValidator(_registrations, LoadedConfiguration).Validate();
        _built = true;

        BrokerServices.AddBroker(_services, _registrations);
    }
}
