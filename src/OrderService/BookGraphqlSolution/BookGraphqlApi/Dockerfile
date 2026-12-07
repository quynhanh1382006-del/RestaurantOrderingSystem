FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY ["src/OrderService/OrderService.csproj", "src/OrderService/"]
COPY ["src/OrderService/BookGraphqlSolution/BookGraphqlApi/BookGraphqlApi.csproj", "src/OrderService/BookGraphqlSolution/BookGraphqlApi/"]

RUN dotnet restore "src/OrderService/BookGraphqlSolution/BookGraphqlApi/BookGraphqlApi.csproj"

COPY . .

WORKDIR /src/src/OrderService/BookGraphqlSolution/BookGraphqlApi
RUN dotnet publish "BookGraphqlApi.csproj" -c Release -o /app/publish /p:UseAppHost=false /p:ErrorOnDuplicatePublishOutputFiles=false
FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS final
WORKDIR /app

COPY --from=build /app/publish .

ENV ASPNETCORE_URLS=http://+:5295
EXPOSE 5295

ENTRYPOINT ["dotnet", "BookGraphqlApi.dll"]